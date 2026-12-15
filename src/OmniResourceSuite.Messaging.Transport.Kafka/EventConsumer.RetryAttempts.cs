using Infrastructure.Messaging.Idempotency.Abstractions;
using Microsoft.Extensions.DependencyInjection;

namespace Infrastructure.Messaging.Kafka;

/// <inheritdoc />
public sealed partial class EventConsumer
{
    private async Task<int> ResolveFailureAttemptAsync(
        ConsumeResult<Ignore, byte[]> result,
        ConsumerFailure failure,
        string? schemaId,
        int? schemaVersion,
        string? contentType,
        CancellationToken ct)
    {
        if (failure.Category is not ConsumerFailureCategory.TransientInfrastructure)
            return 1;

        var key = CreateRetryAttemptKey(result);
        var logicalRoute = ResolveInboundRoute(result.Topic, schemaId);
        var metadata = new ConsumerRetryAttemptMetadata(
            Name,
            logicalRoute,
            schemaId,
            schemaVersion,
            contentType);

        try
        {
            await using var scope = _scopeFactory.CreateAsyncScope();
            var store = scope.ServiceProvider.GetRequiredService<IConsumerRetryAttemptStore>();
            var attempt = await store.IncrementAsync(key, metadata, ct);
            var resumed = attempt.Attempt > 1;

            KafkaTelemetry.RecordConsumerRetryAttempt(
                Name,
                result.Topic,
                ConsumerRetryAttemptOutcome.Recorded,
                resumed);

            if (resumed)
            {
                _logger.LogInformation(
                    "[{Consumer}] using persisted retry attempt {Attempt}/{MaxProcessingAttempts} for {Topic} partition {Partition} offset {Offset}.",
                    Name,
                    attempt.Attempt,
                    _maxProcessingAttempts,
                    result.Topic,
                    result.Partition.Value,
                    result.Offset.Value);
            }

            return attempt.Attempt;
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception exception)
        {
            KafkaTelemetry.RecordConsumerRetryAttempt(
                Name,
                result.Topic,
                ConsumerRetryAttemptOutcome.StoreError,
                false);

            _logger.LogError(
                exception,
                "[{Consumer}] retry-attempt store increment failed for {Topic} partition {Partition} offset {Offset}.",
                Name,
                result.Topic,
                result.Partition.Value,
                result.Offset.Value);

            if (exception is RetryAttemptStoreException)
                throw;

            throw new RetryAttemptStoreException("Consumer retry-attempt store increment failed.", exception);
        }
    }

    private void TrackRetryAttemptClear(ConsumeResult<Ignore, byte[]> result)
    {
        if (_commitOptions.EnableAutoCommit)
            return;

        var offset = result.TopicPartitionOffset;
        if (_pendingRetryAttemptClears.Contains(offset))
            return;

        _pendingRetryAttemptClears.Add(offset);
    }

    private async Task ClearCommittedRetryAttemptsAsync(
        IReadOnlyCollection<TopicPartitionOffset> committedOffsets,
        CancellationToken ct)
    {
        if (committedOffsets.Count is 0 || _pendingRetryAttemptClears.Count is 0)
            return;

        var clearableOffsets = _pendingRetryAttemptClears
            .Where(pending => IsOffsetCommitted(pending, committedOffsets))
            .ToArray();

        foreach (var offset in clearableOffsets)
        {
            if (await ClearRetryAttemptAsync(offset, ct))
                _pendingRetryAttemptClears.Remove(offset);
        }
    }

    private void RemovePendingRetryAttemptClears(IEnumerable<TopicPartitionOffset> revokedOffsets)
    {
        var revokedPartitions = revokedOffsets
            .Select(static offset => offset.TopicPartition)
            .ToHashSet();

        _pendingRetryAttemptClears.RemoveAll(pending => revokedPartitions.Contains(pending.TopicPartition));
    }

    private async Task<bool> ClearRetryAttemptAsync(TopicPartitionOffset offset, CancellationToken ct)
    {
        var key = CreateRetryAttemptKey(offset);

        try
        {
            await using var scope = _scopeFactory.CreateAsyncScope();
            var store = scope.ServiceProvider.GetRequiredService<IConsumerRetryAttemptStore>();
            var cleared = await store.ClearAsync(key, ct);

            if (!cleared)
                return true;

            KafkaTelemetry.RecordConsumerRetryAttempt(
                Name,
                offset.Topic,
                ConsumerRetryAttemptOutcome.Cleared,
                false);

            return true;
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception exception)
        {
            KafkaTelemetry.RecordConsumerRetryAttempt(
                Name,
                offset.Topic,
                ConsumerRetryAttemptOutcome.ClearFailed,
                false);

            _logger.LogWarning(
                exception,
                "[{Consumer}] retry-attempt store clear failed for {Topic} partition {Partition} offset {Offset}; cleanup retention will remove stale attempt state.",
                Name,
                offset.Topic,
                offset.Partition.Value,
                offset.Offset.Value);

            return false;
        }
    }

    private ConsumerRetryAttemptKey CreateRetryAttemptKey(ConsumeResult<Ignore, byte[]> result)
        => CreateRetryAttemptKey(result.TopicPartitionOffset);

    private ConsumerRetryAttemptKey CreateRetryAttemptKey(TopicPartitionOffset offset)
        => new(
            KafkaTransportBindingModule.TransportName,
            Name,
            offset.Topic,
            $"{offset.Partition.Value}:{offset.Offset.Value}");

    private static bool IsOffsetCommitted(
        TopicPartitionOffset pendingOffset,
        IReadOnlyCollection<TopicPartitionOffset> committedOffsets) =>
        committedOffsets.Any(committed =>
            committed.TopicPartition == pendingOffset.TopicPartition
            && pendingOffset.Offset.Value < committed.Offset.Value);
}
