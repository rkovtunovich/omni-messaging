using System.Collections.Concurrent;
using Infrastructure.Messaging.Runtime.Envelopes;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Infrastructure.Messaging.Runtime.Processing;

public sealed class InboundMessageProcessor(
    IInboundEventDecoder decoder,
    IEventDispatcher dispatcher,
    IEventDispatchOptionsResolver dispatchOptionsResolver,
    IIdempotencyKeyResolver idempotencyKeyResolver,
    IServiceScopeFactory scopeFactory,
    IInboundFailureClassifier failureClassifier,
    IInboundProcessingPolicyResolver policyResolver,
    IConsumerIdempotencyOptionsResolver idempotencyOptionsResolver,
    EventEnvelopeProfile envelopeProfile,
    IGuidGenerator guidGenerator,
    TimeProvider timeProvider,
    ILogger<InboundMessageProcessor> logger) : IInboundMessageProcessor
{
    private readonly ConcurrentDictionary<TransportDeliveryIdentity, IdempotencyClaim> pendingDeadLetters = new();
    private readonly string ownerId = $"{Environment.ProcessId}:{guidGenerator.Create():N}";

    /// <summary>
    /// Creates a standalone processor using host-wide defaults. Adapter compositions
    /// use the resolver constructor to supply effective per-subscription options.
    /// </summary>
    public InboundMessageProcessor(
        IInboundEventDecoder decoder,
        IEventDispatcher dispatcher,
        IEventDispatchOptionsResolver dispatchOptionsResolver,
        IIdempotencyKeyResolver idempotencyKeyResolver,
        IServiceScopeFactory scopeFactory,
        IInboundFailureClassifier failureClassifier,
        IInboundProcessingPolicyResolver policyResolver,
        IOptions<IdempotencyOptions> idempotencyOptions,
        EventEnvelopeProfile envelopeProfile,
        IGuidGenerator guidGenerator,
        TimeProvider timeProvider,
        ILogger<InboundMessageProcessor> logger)
        : this(decoder, dispatcher, dispatchOptionsResolver, idempotencyKeyResolver,
            scopeFactory, failureClassifier, policyResolver,
            new DefaultConsumerIdempotencyOptionsResolver(idempotencyOptions),
            envelopeProfile, guidGenerator, timeProvider, logger)
    {
    }

    public async Task<MessageDispositionResult> ProcessAsync(
        InboundTransportMessage message,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(message);

        var startedAtTimestamp = System.Diagnostics.Stopwatch.GetTimestamp();
        using var activity = InboundMessagingTelemetry.StartActivity(message, envelopeProfile.Headers);

        try
        {
            var result = await ProcessCoreAsync(message, ct);
            InboundMessagingTelemetry.CompleteActivity(
                activity,
                message,
                envelopeProfile.Headers,
                result,
                startedAtTimestamp);
            return result;
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            InboundMessagingTelemetry.CancelActivity(
                activity,
                message,
                envelopeProfile.Headers,
                startedAtTimestamp);
            throw;
        }
        catch (Exception exception)
        {
            InboundMessagingTelemetry.FailActivity(
                activity,
                message,
                envelopeProfile.Headers,
                exception,
                startedAtTimestamp);
            throw;
        }
    }

    private async Task<MessageDispositionResult> ProcessCoreAsync(
        InboundTransportMessage message,
        CancellationToken ct)
    {
        await using var scope = scopeFactory.CreateAsyncScope();
        var idempotencyStore = scope.ServiceProvider.GetRequiredService<IConsumerIdempotencyStore>();
        var retryAttemptStore = scope.ServiceProvider.GetRequiredService<IConsumerRetryAttemptStore>();
        IdempotencyClaim? claim = null;
        Contracts.Events.IEvent? @event = null;

        try
        {
            var options = idempotencyOptionsResolver.Resolve(message.SubscriptionKey);
            claim = await TryClaimAsync(message, null, idempotencyStore, options, ct);
            var claimDisposition = ResolveClaimDisposition(message, claim);
            if (claimDisposition is not null)
                return claimDisposition;

            @event = decoder.Decode(message);
            if (claim is null)
            {
                claim = await TryClaimAsync(message, @event, idempotencyStore, options, ct);
                claimDisposition = ResolveClaimDisposition(message, claim);
                if (claimDisposition is not null)
                    return claimDisposition;
            }

            var dispatchOptions = dispatchOptionsResolver.Resolve(message.SubscriptionKey, @event);
            await dispatcher.DispatchAsync(@event, ct, dispatchOptions);
            await MarkCompletedAsync(claim, idempotencyStore, ct);

            return MessageDispositionResult.Complete();
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception exception)
        {
            var failure = failureClassifier.Classify(exception);
            if (failure.MustHalt)
                return MessageDispositionResult.Halt("halted", exception, failure.Category);

            if (failure.IsRetryable)
            {
                try
                {
                    var retryResult = await ResolveRetryAsync(
                        message,
                        @event,
                        exception,
                        failure,
                        retryAttemptStore,
                        ct);
                    if (retryResult.Disposition is MessageDisposition.Retry)
                        return retryResult;
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception retryException)
                {
                    var retryFailure = failureClassifier.Classify(retryException);
                    return MessageDispositionResult.Halt(
                        "retry-accounting-failed",
                        retryException,
                        retryFailure.Category);
                }
            }

            if (claim is not null)
                pendingDeadLetters[message.DeliveryIdentity] = claim;

            return MessageDispositionResult.DeadLetter(
                "dead-letter",
                exception,
                failure.Category);
        }
    }

    public async Task ConfirmDeadLetterAsync(
        InboundTransportMessage message,
        MessageDispositionResult result,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(result);

        if (result.Disposition is not MessageDisposition.DeadLetter)
            throw new ArgumentException("Only a dead-letter disposition can be confirmed.", nameof(result));

        await using var scope = scopeFactory.CreateAsyncScope();
        var idempotencyStore = scope.ServiceProvider.GetRequiredService<IConsumerIdempotencyStore>();

        if (pendingDeadLetters.TryRemove(message.DeliveryIdentity, out var claim)
            && claim.RecordId is { } recordId)
        {
            try
            {
                await idempotencyStore.MarkFailedAsync(
                    recordId,
                    ownerId,
                    result.FailureCategory ?? result.Outcome,
                    ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (IdempotencyStoreException)
            {
                throw;
            }
            catch (Exception exception)
            {
                throw new IdempotencyStoreException("Idempotency store mark-failed failed.", exception);
            }
        }
    }

    private async Task<IdempotencyClaim?> TryClaimAsync(
        InboundTransportMessage message,
        Contracts.Events.IEvent? @event,
        IConsumerIdempotencyStore idempotencyStore,
        IdempotencyOptions options,
        CancellationToken ct)
    {
        if (!options.Enabled)
            return null;

        var scope = ResolveIdempotencyScope(message, @event, options);
        var token = idempotencyKeyResolver.TryResolve(
            scope,
            message.LogicalRoute,
            message.Headers,
            @event);
        if (token is null)
            return null;

        try
        {
            return await idempotencyStore.TryClaimAsync(token, ownerId, options, ct);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (IdempotencyStoreException)
        {
            throw;
        }
        catch (Exception exception)
        {
            throw new IdempotencyStoreException("Idempotency store claim failed.", exception);
        }
    }

    private MessageDispositionResult? ResolveClaimDisposition(
        InboundTransportMessage message,
        IdempotencyClaim? claim)
    {
        if (claim is null or { Status: IdempotencyClaimStatus.Proceed })
            return null;

        if (claim.Status is IdempotencyClaimStatus.InProgressOther)
            return MessageDispositionResult.Retry(
                "idempotency-in-progress",
                ResolveIdempotencyRetryDelay(message, claim),
                failureCategory: "idempotency-in-progress");

        return MessageDispositionResult.Complete("duplicate");
    }

    private TimeSpan ResolveIdempotencyRetryDelay(
        InboundTransportMessage message,
        IdempotencyClaim claim)
    {
        var policy = policyResolver.Resolve(message.SubscriptionKey);
        var fallbackDelay = policy.ResolveRetryDelay(Math.Max(1, claim.Attempt));
        if (claim.LockedUntilUtc is not { } lockedUntilUtc)
            return fallbackDelay;

        var leaseRemaining = lockedUntilUtc - timeProvider.GetUtcNow();
        if (leaseRemaining <= TimeSpan.Zero)
            return fallbackDelay;

        return leaseRemaining + TimeSpan.FromMilliseconds(Random.Shared.Next(50, 200));
    }

    private async Task<MessageDispositionResult> ResolveRetryAsync(
        InboundTransportMessage message,
        Contracts.Events.IEvent? @event,
        Exception exception,
        InboundFailureClassification failure,
        IConsumerRetryAttemptStore retryAttemptStore,
        CancellationToken ct)
    {
        var policy = policyResolver.Resolve(message.SubscriptionKey);
        ConsumerRetryAttempt attempt;
        try
        {
            attempt = await retryAttemptStore.IncrementAsync(
                ToRetryKey(message.DeliveryIdentity),
                new ConsumerRetryAttemptMetadata(
                    message.SubscriptionKey,
                    message.LogicalRoute,
                    @event?.SchemaId,
                    @event?.Version,
                    message.Headers.GetValueOrDefault(envelopeProfile.Headers.ContentType)),
                ct);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (RetryAttemptStoreException)
        {
            throw;
        }
        catch (Exception storeException)
        {
            throw new RetryAttemptStoreException("Consumer retry-attempt store increment failed.", storeException);
        }

        logger.LogWarning(
            exception,
            "Inbound message on route {LogicalRoute} for subscription {Subscription} will retry at attempt {Attempt}/{MaximumAttempts} ({Category}).",
            message.LogicalRoute,
            message.SubscriptionKey,
            attempt.Attempt,
            policy.MaximumAttempts,
            failure.Category);

        return attempt.Attempt < policy.MaximumAttempts
            ? MessageDispositionResult.Retry(
                "retry",
                policy.ResolveRetryDelay(attempt.Attempt),
                exception,
                failure.Category)
            : MessageDispositionResult.DeadLetter(
                "retry-exhausted",
                exception,
                failure.Category);
    }

    private async Task MarkCompletedAsync(
        IdempotencyClaim? claim,
        IConsumerIdempotencyStore idempotencyStore,
        CancellationToken ct)
    {
        if (claim?.RecordId is not { } recordId)
            return;

        try
        {
            await idempotencyStore.MarkCompletedAsync(recordId, ownerId, ct);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (IdempotencyStoreException)
        {
            throw;
        }
        catch (Exception exception)
        {
            throw new IdempotencyStoreException("Idempotency store mark-completed failed.", exception);
        }
    }

    private string ResolveIdempotencyScope(
        InboundTransportMessage message,
        Contracts.Events.IEvent? @event,
        IdempotencyOptions options)
    {
        if (options.ScopeMode is not IdempotencyScopeMode.Handler)
            return message.SubscriptionKey;

        var schemaId = @event?.SchemaId
            ?? message.Headers.GetValueOrDefault(envelopeProfile.Headers.SchemaId);
        return string.IsNullOrWhiteSpace(schemaId)
            ? message.SubscriptionKey
            : $"{message.SubscriptionKey}:{schemaId}";
    }

    private static ConsumerRetryAttemptKey ToRetryKey(TransportDeliveryIdentity identity) => new(
        identity.TransportName,
        identity.SubscriptionKey,
        identity.DestinationKey,
        identity.StableDeliveryKey);
}
