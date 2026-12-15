using System.Diagnostics;
using System.Text.Json;
using Infrastructure.Messaging.Abstraction;
using Infrastructure.Messaging.Runtime.Envelopes;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Infrastructure.Messaging.Outbox;

/// <summary>
/// Background service that dispatches persisted outbox messages to the event publisher.
/// </summary>
public sealed class OutboxDispatcher<TDbContext> : BackgroundService
    where TDbContext : DbContext, IOutboxDbContext
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly ITransportBindingCatalog bindingCatalog;
    private readonly ITransportAdapterRegistry adapterRegistry;
    private readonly TransportAdapterCapabilityValidator capabilityValidator;
    private readonly IOptions<OutboxOptions> _options;
    private readonly IOutboxPublishFailureClassifier _failureClassifier;
    private readonly IGuidGenerator _guidGenerator;
    private readonly EventEnvelopeHeaderNames _headerNames;
    private readonly ILogger<OutboxDispatcher<TDbContext>> _logger;

    public OutboxDispatcher(
        IServiceScopeFactory scopeFactory,
        ITransportBindingCatalog bindingCatalog,
        ITransportAdapterRegistry adapterRegistry,
        TransportAdapterCapabilityValidator capabilityValidator,
        IOptions<OutboxOptions> options,
        IOutboxPublishFailureClassifier failureClassifier,
        IGuidGenerator guidGenerator,
        EventEnvelopeProfile envelopeProfile,
        ILogger<OutboxDispatcher<TDbContext>> logger)
    {
        ArgumentNullException.ThrowIfNull(scopeFactory);
        ArgumentNullException.ThrowIfNull(bindingCatalog);
        ArgumentNullException.ThrowIfNull(adapterRegistry);
        ArgumentNullException.ThrowIfNull(capabilityValidator);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(failureClassifier);
        ArgumentNullException.ThrowIfNull(guidGenerator);
        ArgumentNullException.ThrowIfNull(envelopeProfile);
        ArgumentNullException.ThrowIfNull(logger);

        _scopeFactory = scopeFactory;
        this.bindingCatalog = bindingCatalog;
        this.adapterRegistry = adapterRegistry;
        this.capabilityValidator = capabilityValidator;
        _options = options;
        _failureClassifier = failureClassifier;
        _guidGenerator = guidGenerator;
        _headerNames = envelopeProfile.Headers;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var batchFullyDispatched = await DispatchPendingAsync(stoppingToken);
                if (batchFullyDispatched)
                    continue;
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception exception)
            {
                _logger.LogError(exception, "Outbox dispatch cycle failed.");
            }

            try
            {
                await Task.Delay(_options.Value.PollInterval, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
        }
    }

    internal async Task<bool> DispatchPendingAsync(CancellationToken ct)
    {
        await using var scope = _scopeFactory.CreateAsyncScope();
        var dbContext = scope.ServiceProvider.GetRequiredService<TDbContext>();
        var serializerOptions = scope.ServiceProvider.GetService<IOptions<JsonSerializerOptions>>();
        var stateHandlers = scope.ServiceProvider
            .GetServices<IOutboxMessageStateHandler<TDbContext>>()
            .ToArray();

        await ReleaseStaleInProgressMessagesAsync(dbContext, ct);

        var dispatchStartedAtUtc = DateTimeOffset.UtcNow;
        var pendingCount = await dbContext.OutboxMessages
            .AsNoTracking()
            .LongCountAsync(message => message.State == OutboxMessageState.Pending, ct);

        var duePendingSnapshots = await TryLoadDuePendingSnapshotsAsync(
            dbContext,
            pendingCount,
            dispatchStartedAtUtc,
            ct);

        OutboxTelemetry.RecordPendingMessages(pendingCount);
        if (duePendingSnapshots is not null)
            OutboxTelemetry.RecordDuePendingMessages(duePendingSnapshots);

        if (pendingCount is 0)
            return false;

        var batchSize = _options.Value.BatchSize;
        var pending = await dbContext.OutboxMessages
            .AsNoTracking()
            .Where(message => message.State == OutboxMessageState.Pending
                && (message.NextAttemptAtUtc == null || message.NextAttemptAtUtc <= dispatchStartedAtUtc)
                && (message.OrderingKey == null
                    || !dbContext.OutboxMessages.Any(predecessor =>
                        predecessor.LogicalRoute == message.LogicalRoute
                        && predecessor.OrderingKey == message.OrderingKey
                        && predecessor.EnqueueSequence < message.EnqueueSequence
                        && (predecessor.State == OutboxMessageState.InProgress
                            || predecessor.State == OutboxMessageState.Failed
                            || (predecessor.State == OutboxMessageState.Pending
                                && predecessor.NextAttemptAtUtc != null
                                && predecessor.NextAttemptAtUtc > dispatchStartedAtUtc)))))
            .OrderBy(message => message.EnqueueSequence)
            .Take(batchSize)
            .ToListAsync(ct);

        if (pending.Count is 0)
            return false;

        var leaseId = _guidGenerator.Create();
        var reservedIds = new List<Guid>(pending.Count);
        using var leaseCancellation = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var heartbeatFailure = new TaskCompletionSource<Exception>(TaskCreationOptions.RunContinuationsAsynchronously);
        var heartbeatTask = MaintainLeaseAsync(leaseId, heartbeatFailure, leaseCancellation);

        try
        {
            foreach (var message in pending)
            {
                leaseCancellation.Token.ThrowIfCancellationRequested();

                var reservedAt = DateTimeOffset.UtcNow;
                var reservedCount = await dbContext.OutboxMessages
                    .Where(candidate => candidate.OutboxId == message.OutboxId
                        && candidate.State == OutboxMessageState.Pending
                        && (candidate.NextAttemptAtUtc == null || candidate.NextAttemptAtUtc <= reservedAt)
                        && (candidate.OrderingKey == null
                            || !dbContext.OutboxMessages.Any(predecessor =>
                                predecessor.LogicalRoute == candidate.LogicalRoute
                                && predecessor.OrderingKey == candidate.OrderingKey
                                && predecessor.EnqueueSequence < candidate.EnqueueSequence
                                && (predecessor.State == OutboxMessageState.Pending
                                    || predecessor.State == OutboxMessageState.Failed
                                    || (predecessor.State == OutboxMessageState.InProgress
                                        && predecessor.LeaseId != leaseId)))))
                    .ExecuteUpdateAsync(
                        setters => setters
                            .SetProperty(candidate => candidate.State, _ => OutboxMessageState.InProgress)
                            .SetProperty(candidate => candidate.NextAttemptAtUtc, _ => (DateTimeOffset?)null)
                            .SetProperty(candidate => candidate.LeaseId, _ => leaseId)
                            .SetProperty(candidate => candidate.StateUpdatedAtUtc, _ => reservedAt),
                        leaseCancellation.Token);

                if (reservedCount > 0)
                {
                    reservedIds.Add(message.OutboxId);
                    OutboxTelemetry.RecordTransition(message, OutboxTransition.Reserve);
                }
            }

            if (reservedIds.Count is 0)
                return false;

            var reservedMessages = await dbContext.OutboxMessages
                .Where(message => reservedIds.Contains(message.OutboxId) && message.LeaseId == leaseId)
                .OrderBy(message => message.EnqueueSequence)
                .ToListAsync(leaseCancellation.Token);

            var blockedStreams = new HashSet<OutboxStreamKey>();
            var dispatchedCount = 0;

            foreach (var message in reservedMessages)
            {
                leaseCancellation.Token.ThrowIfCancellationRequested();

                if (TryGetStreamKey(message) is { } streamKey && blockedStreams.Contains(streamKey))
                {
                    message.ReleaseLease(DateTimeOffset.UtcNow);
                    await SaveLeaseTransitionAsync(dbContext, message, leaseCancellation.Token);
                    continue;
                }

                await EnsureLeaseOwnershipAsync(dbContext, message, leaseId, leaseCancellation.Token);

                var dispatchStartedAt = Stopwatch.GetTimestamp();
                Activity? activity = null;

                try
                {
                    var outbound = message.ToTransportMessage(
                        serializerOptions?.Value ?? new JsonSerializerOptions(JsonSerializerDefaults.Web));
                    var binding = bindingCatalog.Get(outbound.Binding);
                    var adapter = adapterRegistry.Get(binding.TransportName);
                    capabilityValidator.ValidateMessage(outbound, binding, adapter);
                    activity = OutboxTelemetry.StartDispatchActivity(message, outbound, _headerNames);
                    await adapter.PublishAsync(outbound, leaseCancellation.Token);
                    message.MarkDispatched();
                    await NotifyStateHandlersAsync(stateHandlers, dbContext, message, leaseCancellation.Token);
                    OutboxTelemetry.RecordTransition(message, OutboxTransition.Dispatched);
                    OutboxTelemetry.RecordDispatchDuration(message, dispatchStartedAt, "dispatched");
                    OutboxTelemetry.CompleteActivity(activity, "dispatched");
                }
                catch (OperationCanceledException) when (leaseCancellation.Token.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception exception)
                {
                    var attempts = message.Attempts + 1;
                    var options = _options.Value;
                    var failure = _failureClassifier.Classify(exception);

                    if (failure.IsTransient && !HasExceededTransientAttemptBudget(options, attempts))
                    {
                        var retryDelay = CalculateRetryDelay(options, attempts);
                        var nextAttemptAtUtc = DateTimeOffset.UtcNow.Add(retryDelay);
                        message.MarkRetryableFailure(exception, nextAttemptAtUtc);
                    }
                    else
                    {
                        message.MarkFailed(exception);
                    }

                    if (TryGetStreamKey(message) is { } failedStreamKey)
                        blockedStreams.Add(failedStreamKey);

                    await NotifyStateHandlersAsync(stateHandlers, dbContext, message, leaseCancellation.Token);

                    var outcome = OutboxMessageStateToOutcome(message.State);
                    var transition = message.State == OutboxMessageState.Failed
                        ? OutboxTransition.Failed
                        : OutboxTransition.Retry;

                    OutboxTelemetry.RecordTransition(message, transition);
                    OutboxTelemetry.RecordDispatchDuration(message, dispatchStartedAt, outcome);
                    OutboxTelemetry.CompleteActivity(activity, outcome, exception);

                    if (message.State == OutboxMessageState.Pending)
                    {
                        _logger.LogWarning(
                            exception,
                            "Outbox dispatch failed transiently for {OutboxId} after {Attempts} attempts; next retry at {NextAttemptAtUtc} (category: {FailureCategory}).",
                            message.OutboxId,
                            attempts,
                            message.NextAttemptAtUtc,
                            failure.Category);
                    }
                    else
                    {
                        _logger.LogError(
                            exception,
                            "Outbox dispatch failed permanently for {OutboxId} after {Attempts} attempts (category: {FailureCategory}).",
                            message.OutboxId,
                            attempts,
                            failure.Category);
                    }
                }

                finally
                {
                    activity?.Dispose();
                }

                await SaveLeaseTransitionAsync(dbContext, message, leaseCancellation.Token);
                if (message.State is OutboxMessageState.Dispatched)
                    dispatchedCount++;
            }

            return dispatchedCount == batchSize;
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested && heartbeatFailure.Task.IsCompletedSuccessfully)
        {
            var leaseException = new OutboxLeaseLostException(
                $"Outbox lease {leaseId} could not be renewed.",
                heartbeatFailure.Task.Result);
            await ReleaseReservationsAfterFailureAsync(reservedIds, leaseId);
            throw leaseException;
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            await ReleaseReservationsAfterFailureAsync(reservedIds, leaseId);
            throw;
        }
        catch (Exception)
        {
            await ReleaseReservationsAfterFailureAsync(reservedIds, leaseId);
            throw;
        }
        finally
        {
            leaseCancellation.Cancel();
            await heartbeatTask;
        }
    }

    private async Task EnsureLeaseOwnershipAsync(
        TDbContext dbContext,
        OutboxMessage message,
        Guid leaseId,
        CancellationToken ct)
    {
        var renewedAt = DateTimeOffset.UtcNow;
        var renewedCount = await dbContext.OutboxMessages
            .Where(candidate => candidate.OutboxId == message.OutboxId
                && candidate.State == OutboxMessageState.InProgress
                && candidate.LeaseId == leaseId)
            .ExecuteUpdateAsync(
                setters => setters.SetProperty(candidate => candidate.StateUpdatedAtUtc, _ => renewedAt),
                ct);

        if (renewedCount is 0)
            throw new OutboxLeaseLostException($"Outbox lease {leaseId} no longer owns message {message.OutboxId}.");

        message.StateUpdatedAtUtc = renewedAt;
    }

    private static async Task SaveLeaseTransitionAsync(
        TDbContext dbContext,
        OutboxMessage message,
        CancellationToken ct)
    {
        try
        {
            await dbContext.SaveChangesAsync(ct);
        }
        catch (DbUpdateConcurrencyException exception) when (
            exception.Entries.Any(entry => entry.Metadata.ClrType == typeof(OutboxMessage)))
        {
            throw new OutboxLeaseLostException(
                $"Outbox lease ownership changed before message {message.OutboxId} could be persisted.",
                exception);
        }
    }

    private async Task MaintainLeaseAsync(
        Guid leaseId,
        TaskCompletionSource<Exception> heartbeatFailure,
        CancellationTokenSource leaseCancellation)
    {
        var resetAfter = _options.Value.InProgressResetAfter;
        if (resetAfter <= TimeSpan.Zero)
            return;

        var heartbeatInterval = TimeSpan.FromTicks(Math.Max(1, resetAfter.Ticks / 3));

        try
        {
            using var timer = new PeriodicTimer(heartbeatInterval);

            while (await timer.WaitForNextTickAsync(leaseCancellation.Token))
            {
                await using var scope = _scopeFactory.CreateAsyncScope();
                var dbContext = scope.ServiceProvider.GetRequiredService<TDbContext>();
                var renewedAt = DateTimeOffset.UtcNow;

                await dbContext.OutboxMessages
                    .Where(message => message.State == OutboxMessageState.InProgress && message.LeaseId == leaseId)
                    .ExecuteUpdateAsync(
                        setters => setters.SetProperty(message => message.StateUpdatedAtUtc, _ => renewedAt),
                        leaseCancellation.Token);
            }
        }
        catch (OperationCanceledException) when (leaseCancellation.IsCancellationRequested)
        {
        }
        catch (Exception exception)
        {
            heartbeatFailure.TrySetResult(exception);
            leaseCancellation.Cancel();
            throw new OutboxLeaseLostException(
                $"Outbox lease {leaseId} could not be renewed.",
                exception);
        }
    }

    private async Task ReleaseReservationsAfterFailureAsync(
        IReadOnlyCollection<Guid> reservedIds,
        Guid leaseId)
    {
        if (reservedIds is { Count: 0 })
            return;

        try
        {
            using var cleanupCancellation = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            await using var scope = _scopeFactory.CreateAsyncScope();
            var dbContext = scope.ServiceProvider.GetRequiredService<TDbContext>();
            var revertedAt = DateTimeOffset.UtcNow;
            var revertedCount = await dbContext.OutboxMessages
                .Where(message => reservedIds.Contains(message.OutboxId)
                    && message.State == OutboxMessageState.InProgress
                    && message.LeaseId == leaseId)
                .ExecuteUpdateAsync(
                    setters => setters
                        .SetProperty(message => message.State, _ => OutboxMessageState.Pending)
                        .SetProperty(message => message.NextAttemptAtUtc, _ => revertedAt)
                        .SetProperty(message => message.LeaseId, _ => (Guid?)null)
                        .SetProperty(message => message.StateUpdatedAtUtc, _ => revertedAt),
                    cleanupCancellation.Token);

            OutboxTelemetry.RecordTransitionCount(revertedCount, OutboxTransition.Rollback);
        }
        catch (Exception rollbackException)
        {
            _logger.LogError(rollbackException, "Outbox rollback to pending state failed for lease {LeaseId}; manual intervention may be required.", leaseId);
        }
    }

    private async Task NotifyStateHandlersAsync(
        IReadOnlyCollection<IOutboxMessageStateHandler<TDbContext>> stateHandlers,
        TDbContext dbContext,
        OutboxMessage message,
        CancellationToken ct)
    {
        if (stateHandlers is { Count: 0 })
            return;

        foreach (var handler in stateHandlers)
        {
            try
            {
                await handler.HandleStateChangedAsync(dbContext, message, ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception exception)
            {
                _logger.LogError(
                    exception,
                    "Outbox state handler {HandlerType} failed for {OutboxId} after transition to {State}; transition side effects may require repair.",
                    handler.GetType().FullName,
                    message.OutboxId,
                    message.State);
            }
        }
    }

    private async Task ReleaseStaleInProgressMessagesAsync(TDbContext dbContext, CancellationToken ct)
    {
        var resetAfter = _options.Value.InProgressResetAfter;

        if (resetAfter <= TimeSpan.Zero)
            return;

        var cutoff = DateTimeOffset.UtcNow.Subtract(resetAfter);
        var releasedAt = DateTimeOffset.UtcNow;

        var releasedCount = await dbContext.OutboxMessages
            .Where(message => message.State == OutboxMessageState.InProgress && message.StateUpdatedAtUtc <= cutoff)
            .ExecuteUpdateAsync(
                setters => setters
                    .SetProperty(message => message.State, _ => OutboxMessageState.Pending)
                    .SetProperty(message => message.NextAttemptAtUtc, _ => releasedAt)
                    .SetProperty(message => message.LeaseId, _ => (Guid?)null)
                    .SetProperty(message => message.StateUpdatedAtUtc, _ => releasedAt),
                ct);

        if (releasedCount > 0)
        {
            using var activity = OutboxTelemetry.StartReleaseActivity(releasedCount, resetAfter);
            OutboxTelemetry.RecordTransitionCount(releasedCount, OutboxTransition.Released);
            OutboxTelemetry.CompleteActivity(activity, "released");
            _logger.LogWarning("Released {Count} stale in-progress outbox messages.", releasedCount);
        }
    }

    private static async Task<IReadOnlyCollection<OutboxDuePendingSnapshot>> LoadDuePendingSnapshotsAsync(
        TDbContext dbContext,
        DateTimeOffset observedAtUtc,
        CancellationToken ct)
    {
        return await dbContext.OutboxMessages
            .AsNoTracking()
            .Where(message => message.State == OutboxMessageState.Pending
                && (message.NextAttemptAtUtc == null || message.NextAttemptAtUtc <= observedAtUtc))
            .GroupBy(message => new
            {
                message.LogicalRoute,
                message.TransportName,
                message.ContractId,
                message.ContractVersion,
                message.ContentType
            })
            .Select(group => new OutboxDuePendingSnapshot(
                group.Key.LogicalRoute,
                group.Key.TransportName,
                group.Key.ContractId,
                group.Key.ContractVersion,
                group.Key.ContentType,
                group.LongCount(),
                group.Min(message => message.OccurredAtUtc)))
            .ToListAsync(ct);
    }

    private async Task<IReadOnlyCollection<OutboxDuePendingSnapshot>?> TryLoadDuePendingSnapshotsAsync(
        TDbContext dbContext,
        long pendingCount,
        DateTimeOffset observedAtUtc,
        CancellationToken ct)
    {
        if (pendingCount is 0)
            return [];

        try
        {
            return await LoadDuePendingSnapshotsAsync(dbContext, observedAtUtc, ct);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception exception)
        {
            _logger.LogWarning(
                exception,
                "Outbox due-pending telemetry snapshot failed; dispatch will continue without due-pending gauge updates for this cycle.");

            return null;
        }
    }

    private static bool HasExceededTransientAttemptBudget(OutboxOptions options, int attempts)
    {
        return options.MaxTransientAttempts is { } maxAttempts
            && maxAttempts > 0
            && attempts >= maxAttempts;
    }

    private static TimeSpan CalculateRetryDelay(OutboxOptions options, int attempts)
    {
        var initialDelay = NormalizeNonNegative(options.InitialRetryDelay);
        var maxRetryDelay = NormalizeNonNegative(options.MaxRetryDelay);

        if (maxRetryDelay < initialDelay)
            maxRetryDelay = initialDelay;

        var multiplier = double.IsFinite(options.RetryBackoffMultiplier) && options.RetryBackoffMultiplier >= 1
            ? options.RetryBackoffMultiplier
            : 1;

        var exponent = Math.Max(0, attempts - 1);
        var delayMilliseconds = initialDelay.TotalMilliseconds * Math.Pow(multiplier, exponent);

        if (!double.IsFinite(delayMilliseconds))
            delayMilliseconds = maxRetryDelay.TotalMilliseconds;

        var cappedDelay = TimeSpan.FromMilliseconds(Math.Min(delayMilliseconds, maxRetryDelay.TotalMilliseconds));
        var jitter = CalculateJitter(options.RetryJitter);

        return cappedDelay.Add(jitter);
    }

    private static TimeSpan CalculateJitter(TimeSpan jitter)
    {
        var normalizedJitter = NormalizeNonNegative(jitter);
        if (normalizedJitter == TimeSpan.Zero)
            return TimeSpan.Zero;

        return TimeSpan.FromMilliseconds(Random.Shared.NextDouble() * normalizedJitter.TotalMilliseconds);
    }

    private static TimeSpan NormalizeNonNegative(TimeSpan value)
    {
        return value <= TimeSpan.Zero ? TimeSpan.Zero : value;
    }

    private static string OutboxMessageStateToOutcome(OutboxMessageState state)
    {
        return state switch
        {
            OutboxMessageState.Dispatched => "dispatched",
            OutboxMessageState.Failed => "failed",
            OutboxMessageState.Pending => "retry",
            _ => "unknown"
        };
    }

    private static OutboxStreamKey? TryGetStreamKey(OutboxMessage message)
    {
        return message.OrderingKey is { } orderingKey
            ? new OutboxStreamKey(message.LogicalRoute, orderingKey)
            : null;
    }

    private readonly record struct OutboxStreamKey(string LogicalRoute, string OrderingKey);

    private sealed class OutboxLeaseLostException : InvalidOperationException
    {
        public OutboxLeaseLostException(string message)
            : base(message)
        {
        }

        public OutboxLeaseLostException(string message, Exception innerException)
            : base(message, innerException)
        {
        }
    }
}
