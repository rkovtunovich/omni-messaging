using Contracts.Events;
using Infrastructure.Messaging.Runtime.Catalogs;
using Infrastructure.Messaging.Runtime.Envelopes;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Infrastructure.Messaging.Serialization;

/// <summary>
/// Applies the configured policy for events with unknown schemas, including logging or dead-lettering.
/// </summary>
public sealed class UnknownEventPolicy : IUnknownEventPolicy
{
    private readonly UnknownEventPolicyOptions _options;
    private readonly IDeadLetterQueueProducer _deadLetterQueueProducer;
    private readonly ISensitivePayloadStore _sensitivePayloadStore;
    private readonly ILogger<UnknownEventPolicy> _logger;
    private readonly AsyncApiEventMetricSet _metrics;
    private readonly IEventSecurityPolicyCatalog _securityPolicies;
    private readonly TimeProvider _timeProvider;
    private readonly EventEnvelopeHeaderNames headerNames;

    public UnknownEventPolicy(
        IDeadLetterQueueProducer deadLetterQueueProducer,
        ISensitivePayloadStore? sensitivePayloadStore,
        ILogger<UnknownEventPolicy> logger,
        IEventSecurityPolicyCatalog securityPolicies,
        EventEnvelopeProfile envelopeProfile,
        UnknownEventPolicyOptions? options = null,
        AsyncApiEventMetricSet? metrics = null,
        TimeProvider? timeProvider = null)
    {
        _deadLetterQueueProducer = deadLetterQueueProducer;
        _sensitivePayloadStore = sensitivePayloadStore ?? new NullSensitivePayloadStore(NullLogger<NullSensitivePayloadStore>.Instance);
        _logger = logger;
        _securityPolicies = securityPolicies;
        headerNames = (envelopeProfile ?? throw new ArgumentNullException(nameof(envelopeProfile))).Headers;
        _options = options ?? new UnknownEventPolicyOptions();
        _metrics = metrics ?? AsyncApiEventMetrics.Default;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    public async Task HandleAsync(UnknownEventContext context, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(context);

        var schemaId = context.Envelope.RawSchemaId ?? UnknownEventEnvelope.UnknownSchemaId;
        var schemaVersion = context.Envelope.RawSchemaVersion ?? UnknownEventEnvelope.UnknownSchemaVersion;
        var correlationId = string.IsNullOrWhiteSpace(context.Envelope.CorrelationId)
            ? context.Headers.GetHeaderValue(headerNames.CorrelationId)
            : context.Envelope.CorrelationId;
        var traceParent = context.Headers.GetHeaderValue(headerNames.TraceParent);
        var reason = DeadLetterReasonCategory.UnknownSchema.ToString();
        var contentType = context.Headers.GetHeaderValue(headerNames.ContentType) ?? "<unknown>";

        _metrics.UnknownSchemaCounter.Add(
            1,
            KeyValuePair.Create<string, object?>("logical_route", AsyncApiEventMetrics.NormalizeLabel(context.LogicalRoute)));

        if (_options.Mode == UnknownEventHandlingMode.LogAndSkip)
        {
            _logger.LogWarning(
                "Skipping unknown schema event on route {LogicalRoute} via {TransportName}/{SubscriptionKey}/{DestinationKey} delivery {StableDeliveryKey} (eventId: {EventId}, schemaId: {SchemaId} v{SchemaVersion}, contentType: {ContentType}, correlationId: {CorrelationId}, traceparent: {TraceParent}) reason: {Reason}",
                context.LogicalRoute,
                context.DeliveryIdentity.TransportName,
                context.DeliveryIdentity.SubscriptionKey,
                context.DeliveryIdentity.DestinationKey,
                context.DeliveryIdentity.StableDeliveryKey,
                context.Envelope.EventId,
                schemaId,
                schemaVersion,
                contentType,
                correlationId,
                traceParent,
                reason);

            return;
        }

        var isSensitiveRoute = !_securityPolicies.TryGet(context.LogicalRoute, out var securityPolicy)
            || securityPolicy.IsSensitive;
        var includeRawBytes = _options.IncludeRawBytes && !isSensitiveRoute;
        var rawBytes = includeRawBytes ? context.Envelope.RawPayloadBytes : ReadOnlyMemory<byte>.Empty;
        var blobPointer = context.BlobPointer;

        var metadata = new DeadLetterMetadata(
            context.DeliveryIdentity,
            DeadLetterReasonCategory.UnknownSchema,
            reason,
            _timeProvider.GetUtcNow());

        var shouldPersistPayload = (isSensitiveRoute || !includeRawBytes) && context.Envelope.RawPayloadBytes.Length > 0;

        if (shouldPersistPayload)
        {
            try
            {
                blobPointer ??= await _sensitivePayloadStore
                    .StoreAsync(context.DeliveryIdentity.DestinationKey, context.Envelope.RawPayloadBytes, ct)
                    .ConfigureAwait(false);

                if (blobPointer is null)
                {
                    LogSensitivePayloadStoreFailure(
                        context,
                        schemaId,
                        schemaVersion,
                        contentType,
                        correlationId,
                        traceParent,
                        "store returned null");
                }
            }
            catch (Exception exception)
            {
                LogSensitivePayloadStoreFailure(
                    context,
                    schemaId,
                    schemaVersion,
                    contentType,
                    correlationId,
                    traceParent,
                    "store threw an exception",
                    exception);
            }
        }

        var record = new DeadLetterRecord(
            metadata,
            context.Headers,
            rawBytes,
            blobPointer);

        await _deadLetterQueueProducer.ProduceAsync(record, ct).ConfigureAwait(false);

        _logger.LogError(
            "Dead-lettering unknown schema event on route {LogicalRoute} via {TransportName}/{SubscriptionKey}/{DestinationKey} delivery {StableDeliveryKey} (eventId: {EventId}, schemaId: {SchemaId} v{SchemaVersion}, contentType: {ContentType}, correlationId: {CorrelationId}, traceparent: {TraceParent}) reason: {Reason}",
            context.LogicalRoute,
            context.DeliveryIdentity.TransportName,
            context.DeliveryIdentity.SubscriptionKey,
            context.DeliveryIdentity.DestinationKey,
            context.DeliveryIdentity.StableDeliveryKey,
            context.Envelope.EventId,
            schemaId,
            schemaVersion,
            contentType,
            correlationId,
            traceParent,
            reason);
    }

    private void LogSensitivePayloadStoreFailure(
        UnknownEventContext context,
        string schemaId,
        int schemaVersion,
        string contentType,
        string? correlationId,
        string? traceParent,
        string failureReason,
        Exception? exception = null)
    {
        _logger.LogError(
            exception,
            "Failed to persist sensitive payload for unknown schema event on route {LogicalRoute} via {TransportName}/{SubscriptionKey}/{DestinationKey} delivery {StableDeliveryKey} (eventId: {EventId}, schemaId: {SchemaId} v{SchemaVersion}, contentType: {ContentType}, correlationId: {CorrelationId}, traceparent: {TraceParent}) payload dropped ({FailureReason}).",
            context.LogicalRoute,
            context.DeliveryIdentity.TransportName,
            context.DeliveryIdentity.SubscriptionKey,
            context.DeliveryIdentity.DestinationKey,
            context.DeliveryIdentity.StableDeliveryKey,
            context.Envelope.EventId,
            schemaId,
            schemaVersion,
            contentType,
            correlationId,
            traceParent,
            failureReason);
    }
}
