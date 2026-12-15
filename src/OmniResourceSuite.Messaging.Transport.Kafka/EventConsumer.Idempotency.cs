// Idempotency claim, backoff, and logging behavior for Kafka event processing.
using Infrastructure.Messaging.Idempotency.Abstractions;
using Microsoft.Extensions.DependencyInjection;

namespace Infrastructure.Messaging.Kafka;

/// <inheritdoc />
public sealed partial class EventConsumer
{
    private async Task<IdempotencyClaim?> TryClaimIdempotencyAsync(
        ConsumeResult<Ignore, byte[]> result,
        IReadOnlyDictionary<string, string?> headers,
        string? schemaId,
        object? decodedEvent,
        bool logNoKey,
        CancellationToken ct)
    {
        if (!_idempotencyOptions.Enabled)
            return null;

        if (string.IsNullOrWhiteSpace(schemaId) && decodedEvent is null)
            return null;

        var idempotencyScope = ResolveIdempotencyScope(schemaId);
        var logicalRoute = ResolveInboundRoute(result.Topic, schemaId);
        var token = _idempotencyKeyResolver.TryResolve(
            idempotencyScope,
            logicalRoute,
            headers,
            decodedEvent);
        if (token is null)
        {
            if (logNoKey)
            {
                LogIdempotencyNoKey(result);
                KafkaTelemetry.RecordConsumerIdempotency(Name, result.Topic, IdempotencyClaimResult.NoKey);
            }

            return null;
        }

        using var serviceScope = _scopeFactory.CreateScope();
        var store = serviceScope.ServiceProvider.GetRequiredService<IConsumerIdempotencyStore>();
        try
        {
            var claim = await store.TryClaimAsync(token, _idempotencyOwnerId, _idempotencyOptions, ct);
            var resultLabel = ResolveIdempotencyClaimResult(claim);
            LogIdempotencyClaimResult(result, claim.Status, claim.Attempt, resultLabel);
            KafkaTelemetry.RecordConsumerIdempotency(Name, result.Topic, resultLabel);

            if (resultLabel == IdempotencyClaimResult.Takeover)
            {
                _logger.LogWarning(
                    "[{Consumer}] took over idempotency claim for {Topic} (attempt {Attempt}).",
                    Name,
                    result.Topic,
                    claim.Attempt);
            }

            return claim;
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception exception)
        {
            LogIdempotencyStoreFailure(result, exception, "claim");
            KafkaTelemetry.RecordConsumerIdempotencyStoreError(Name, result.Topic);
            throw new IdempotencyStoreException("Idempotency store claim failed.", exception);
        }
    }

    private async Task MarkIdempotencyCompletedAsync(
        string topic,
        IdempotencyClaim? claim,
        CancellationToken ct)
    {
        if (claim?.RecordId is not Guid recordId)
            return;

        using var scope = _scopeFactory.CreateScope();
        var store = scope.ServiceProvider.GetRequiredService<IConsumerIdempotencyStore>();
        using var timeoutCts = CreateIdempotencyOperationCancellation(ct);
        try
        {
            await store.MarkCompletedAsync(recordId, _idempotencyOwnerId, timeoutCts.Token);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception exception)
        {
            LogIdempotencyStoreFailure(topic, exception, "mark-completed");
            KafkaTelemetry.RecordConsumerIdempotencyStoreError(Name, topic);
            throw new IdempotencyStoreException("Idempotency store mark-completed failed.", exception);
        }
    }

    private async Task MarkIdempotencyFailedAsync(
        ConsumeResult<Ignore, byte[]> result,
        IdempotencyClaim? claim,
        ConsumerFailure failure,
        CancellationToken ct)
    {
        if (claim?.RecordId is not Guid recordId)
            return;

        using var scope = _scopeFactory.CreateScope();
        var store = scope.ServiceProvider.GetRequiredService<IConsumerIdempotencyStore>();
        using var timeoutCts = CreateIdempotencyOperationCancellation(ct);
        try
        {
            await store.MarkFailedAsync(recordId, _idempotencyOwnerId, failure.Category.ToString(), timeoutCts.Token);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception exception)
        {
            LogIdempotencyStoreFailure(result, exception, "mark-failed");
            KafkaTelemetry.RecordConsumerIdempotencyStoreError(Name, result.Topic);
            throw new IdempotencyStoreException("Idempotency store mark-failed failed.", exception);
        }
    }

    private static CancellationTokenSource CreateIdempotencyOperationCancellation(CancellationToken ct)
    {
        var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        timeoutCts.CancelAfter(TimeSpan.FromSeconds(5));
        return timeoutCts;
    }

    private TimeSpan CalculateIdempotencyBackoff(IdempotencyClaim claim)
    {
        if (claim.LockedUntilUtc is null)
            return _transientConsumeDelay(Math.Max(1, claim.Attempt));

        var now = _timeProvider.GetUtcNow();
        if (claim.LockedUntilUtc <= now)
            return _transientConsumeDelay(Math.Max(1, claim.Attempt));

        var delay = claim.LockedUntilUtc.Value - now;
        var jitter = TimeSpan.FromMilliseconds(Random.Shared.Next(50, 200));

        return delay + jitter;
    }

    private string ResolveIdempotencyScope(string? schemaId)
    {
        return _idempotencyOptions.ScopeMode switch
        {
            IdempotencyScopeMode.Consumer => Name,
            IdempotencyScopeMode.Handler => string.IsNullOrWhiteSpace(schemaId) ? Name : $"{Name}:{schemaId}",
            _ => Name
        };
    }

    private static IdempotencyClaimResult ResolveIdempotencyClaimResult(IdempotencyClaim claim)
    {
        if (claim.Status == IdempotencyClaimStatus.Proceed && claim.Attempt > 1)
            return IdempotencyClaimResult.Takeover;

        return claim.Status switch
        {
            IdempotencyClaimStatus.Proceed => IdempotencyClaimResult.Proceed,
            IdempotencyClaimStatus.AlreadyProcessed => IdempotencyClaimResult.AlreadyProcessed,
            IdempotencyClaimStatus.InProgressOther => IdempotencyClaimResult.InProgressOther,
            IdempotencyClaimStatus.PreviouslyFailed => IdempotencyClaimResult.FailedSkip,
            _ => IdempotencyClaimResult.Proceed
        };
    }

    private void LogIdempotencyClaimResult(
        ConsumeResult<Ignore, byte[]> result,
        IdempotencyClaimStatus status,
        int attempt,
        IdempotencyClaimResult resultLabel)
    {
        _logger.LogDebug(
            "[{Consumer}] idempotency claim for {Topic} partition {Partition} offset {Offset} returned {Status} (attempt {Attempt}, result {Result}).",
            Name,
            result.Topic,
            result.Partition.Value,
            result.Offset.Value,
            status,
            attempt,
            resultLabel);
    }

    private void LogIdempotencyNoKey(ConsumeResult<Ignore, byte[]> result)
    {
        _logger.LogDebug(
            "[{Consumer}] idempotency claim skipped for {Topic} partition {Partition} offset {Offset}: no key resolved.",
            Name,
            result.Topic,
            result.Partition.Value,
            result.Offset.Value);
    }

    private void LogIdempotencyStoreFailure(ConsumeResult<Ignore, byte[]> result, Exception exception, string operation)
    {
        LogIdempotencyStoreFailure(result.Topic, exception, operation, result.Partition.Value, result.Offset.Value);
    }

    private void LogIdempotencyStoreFailure(
        string topic,
        Exception exception,
        string operation,
        int? partition = null,
        long? offset = null)
    {
        _logger.LogError(
            exception,
            "[{Consumer}] idempotency store {Operation} failed for {Topic} partition {Partition} offset {Offset}.",
            Name,
            operation,
            topic,
            partition ?? -1,
            offset ?? -1);
    }

    private void LogIdempotencySkip(ConsumeResult<Ignore, byte[]> result, IdempotencyClaim claim)
    {
        _logger.LogInformation(
            "[{Consumer}] skipping {Topic} partition {Partition} offset {Offset} due to idempotency status {Status} (attempt {Attempt}).",
            Name,
            result.Topic,
            result.Partition.Value,
            result.Offset.Value,
            claim.Status,
            claim.Attempt);
    }

    private void LogIdempotencyBackoff(
        ConsumeResult<Ignore, byte[]> result,
        IdempotencyClaim claim,
        TimeSpan delay)
    {
        _logger.LogInformation(
            "[{Consumer}] waiting {Delay} before retrying {Topic} partition {Partition} offset {Offset} due to in-progress idempotency claim (attempt {Attempt}).",
            Name,
            delay,
            result.Topic,
            result.Partition.Value,
            result.Offset.Value,
            claim.Attempt);
    }
}
