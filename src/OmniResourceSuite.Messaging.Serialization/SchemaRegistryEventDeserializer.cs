using System.Text;
using System.Text.Json;
using Contracts.Events;
using FluentValidation;
using Infrastructure.Messaging.Runtime.Catalogs;
using Infrastructure.Messaging.Runtime.Envelopes;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Infrastructure.Messaging.Serialization;

/// <summary>
/// Deserializes events using schema registry metadata, codec registry resolution, and optional FluentValidation validators.
/// </summary>
/// <param name="metadataReader">Reads schema identifiers, content types, and related metadata from event headers and payloads.</param>
/// <param name="codecRegistry">Resolves codecs for supported content types, enabling payload decoding.</param>
/// <param name="envelopeProfile">Defines the governed header names used to hydrate envelope metadata.</param>
/// <param name="validators">Optional validators keyed by CLR event type to enforce event integrity after decoding.</param>
/// <param name="metrics">Optional metrics sink used to emit decode outcomes.</param>
/// <param name="logger">Logger used to record deserialization failures.</param>
public sealed class SchemaRegistryEventDeserializer(
    IEventMetadataReader metadataReader,
    IEventCodecRegistry codecRegistry,
    EventEnvelopeProfile envelopeProfile,
    IReadOnlyDictionary<Type, IValidator>? validators = null,
    AsyncApiEventMetricSet? metrics = null,
    ILogger<SchemaRegistryEventDeserializer>? logger = null) : IEventDeserializer
{
    private readonly EventEnvelopeHeaderNames headerNames =
        (envelopeProfile ?? throw new ArgumentNullException(nameof(envelopeProfile))).Headers;
    private readonly AsyncApiEventMetricSet _metrics = metrics ?? AsyncApiEventMetrics.Default;
    private readonly ILogger<SchemaRegistryEventDeserializer> _logger = logger ?? NullLogger<SchemaRegistryEventDeserializer>.Instance;
    private readonly IReadOnlyDictionary<Type, IValidator> _validators = validators ?? new Dictionary<Type, IValidator>();

    public IEvent Deserialize(EventDeserializationRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);

        EventMetadata metadata;

        try
        {
            metadata = metadataReader.Read(request);
        }
        catch (UnknownSchemaException exception)
        {
            metadata = new EventMetadata(
                exception.SchemaId ?? UnknownEventEnvelope.UnknownSchemaId,
                exception.SchemaVersion ?? UnknownEventEnvelope.UnknownSchemaVersion,
                request.RouteDescriptor.DefaultContentType);

            RecordDecodeOutcome(request.LogicalRoute, metadata.ContentType, AsyncApiDecodeStatus.UnknownSchema);
            LogFailure(request, metadata, null, exception.Message, exception, LogLevel.Error);
            throw;
        }

        if (!TryResolveSchemaDescriptor(metadata, request.SchemaRegistry, request.Payload, out var descriptor, out var @event))
        {
            RecordDecodeOutcome(request.LogicalRoute, metadata.ContentType, AsyncApiDecodeStatus.UnknownSchema);
            LogFailure(request, metadata, @event, BuildUnknownSchemaReason(metadata), null, LogLevel.Warning);
            return @event!;
        }

        var resolvedDescriptor = descriptor ?? throw new UnknownSchemaException(metadata.SchemaId, metadata.SchemaVersion);

        IEvent? decodedEvent = null;

        try
        {
            EnsureAllowedContentType(metadata.ContentType, request.RouteDescriptor, resolvedDescriptor);
            var codec = ResolveCodec(metadata.ContentType, request.LogicalRoute);

            decodedEvent = Decode(metadata, resolvedDescriptor, codec, request.Payload, request.SerializerOptions);
            EnsureSchemaIdentityMatches(metadata, decodedEvent);
            HydrateEnvelopeMetadata(metadata, request, decodedEvent);
            Validate(decodedEvent, resolvedDescriptor.ClrType);
            RecordDecodeOutcome(request.LogicalRoute, metadata.ContentType, AsyncApiDecodeStatus.Success);

            return decodedEvent;
        }
        catch (CodecNotSupportedException exception)
        {
            RecordDecodeOutcome(request.LogicalRoute, metadata.ContentType, AsyncApiDecodeStatus.DecodeFailed);
            LogFailure(request, metadata, decodedEvent, exception.Message, exception);
            throw;
        }
        catch (ValidationException exception)
        {
            RecordDecodeOutcome(request.LogicalRoute, metadata.ContentType, AsyncApiDecodeStatus.ValidationFailed);
            _metrics.ValidationFailedCounter.Add(
                1,
                KeyValuePair.Create<string, object?>("logicalRoute", AsyncApiEventMetrics.NormalizeLabel(request.LogicalRoute)),
                KeyValuePair.Create<string, object?>("schemaId", AsyncApiEventMetrics.NormalizeLabel(metadata.SchemaId)));
            LogFailure(request, metadata, decodedEvent, exception.Message, exception, LogLevel.Warning);
            throw;
        }
        catch (DecodeException exception)
        {
            RecordDecodeOutcome(request.LogicalRoute, metadata.ContentType, AsyncApiDecodeStatus.DecodeFailed);
            LogFailure(request, metadata, decodedEvent, exception.Message, exception);
            throw;
        }
    }

    private static bool TryResolveSchemaDescriptor(
        EventMetadata metadata,
        IReadOnlyDictionary<string, EventSchemaDescriptor> registry,
        ReadOnlyMemory<byte> payload,
        out EventSchemaDescriptor? descriptor,
        out IEvent? @event)
    {
        ArgumentNullException.ThrowIfNull(registry);

        if (registry.TryGetValue(metadata.SchemaId, out descriptor))
        {
            @event = null;
            // Allow schema version drift between producers and the registry to preserve forward-compatible deserialization.
            return true;
        }

        try
        {
            using var document = JsonDocument.Parse(payload);
            @event = UnknownEventEnvelope.From(document, metadata.SchemaId, metadata.SchemaVersion, metadata.ContentType, payload);
        }
        catch (JsonException)
        {
            @event = UnknownEventEnvelope.From(metadata.SchemaId, metadata.SchemaVersion, metadata.ContentType, payload);
        }

        return false;
    }

    private static void EnsureAllowedContentType(string contentType, EventRouteDescriptor topicDescriptor, EventSchemaDescriptor descriptor)
    {
        var normalized = EventCodecRegistry.NormalizeContentType(contentType);

        if (!topicDescriptor.AllowedContentTypes.Any(allowed => string.Equals(EventCodecRegistry.NormalizeContentType(allowed), normalized, StringComparison.OrdinalIgnoreCase)))
            throw new CodecNotSupportedException(contentType, topicDescriptor.Route);

        if (!descriptor.SupportedContentTypes.Any(allowed => string.Equals(EventCodecRegistry.NormalizeContentType(allowed), normalized, StringComparison.OrdinalIgnoreCase)))
            throw new CodecNotSupportedException(contentType, topicDescriptor.Route, $"ContentType '{contentType}' is not supported by schema '{descriptor.SchemaId}'.");
    }

    private IEventCodec ResolveCodec(string contentType, string logicalRoute)
    {
        if (!codecRegistry.TryResolve(contentType, out var codec) || codec is null)
            throw new CodecNotSupportedException(contentType, logicalRoute);

        return codec;
    }

    private static IEvent Decode(EventMetadata metadata, EventSchemaDescriptor descriptor, IEventCodec codec, ReadOnlyMemory<byte> payload, JsonSerializerOptions serializerOptions)
    {
        try
        {
            var decoded = codec.Decode(payload, descriptor.ClrType, serializerOptions);
            return decoded as IEvent ?? throw new DecodeException(metadata.SchemaId, metadata.ContentType, $"Decoded payload is not assignable to {nameof(IEvent)}.");
        }
        catch (DecodeException exception)
        {
            throw new DecodeException(metadata.SchemaId, metadata.ContentType, exception.Message, exception);
        }
        catch (Exception exception)
        {
            throw new DecodeException(metadata.SchemaId, metadata.ContentType, "Failed to decode event payload.", exception);
        }
    }

    private void HydrateEnvelopeMetadata(EventMetadata metadata, EventDeserializationRequest request, IEvent decodedEvent)
    {
        if (decodedEvent is not IMutableEventEnvelopeMetadata envelope)
            return;

        if (string.IsNullOrWhiteSpace(envelope.SchemaId))
            envelope.SchemaId = metadata.SchemaId;

        if (envelope.Version is 0)
            envelope.Version = metadata.SchemaVersion;

        if (string.IsNullOrWhiteSpace(envelope.EventType))
            envelope.EventType = envelope.SchemaId;

        if (envelope.EventId == Guid.Empty
            && Guid.TryParse(request.Headers.GetHeaderValue(headerNames.EventId), out var eventId))
            envelope.EventId = eventId;

        if (string.IsNullOrWhiteSpace(envelope.CorrelationId))
            envelope.CorrelationId = request.Headers.GetHeaderValue(headerNames.CorrelationId);
    }

    private static void EnsureSchemaIdentityMatches(EventMetadata metadata, IEvent decodedEvent)
    {
        if (string.IsNullOrWhiteSpace(decodedEvent.SchemaId)
            || string.Equals(decodedEvent.SchemaId, metadata.SchemaId, StringComparison.Ordinal))
            return;

        throw new DecodeException(
            metadata.SchemaId,
            metadata.ContentType,
            $"Decoded payload schema '{decodedEvent.SchemaId}' does not match the authoritative schema header '{metadata.SchemaId}'.");
    }

    private void Validate(IEvent @event, Type eventType)
    {
        if (!_validators.TryGetValue(eventType, out var validator))
            return;

        var contextType = typeof(ValidationContext<>).MakeGenericType(eventType);
        var constructor = contextType.GetConstructor([eventType])
            ?? throw new InvalidOperationException($"ValidationContext for '{eventType.FullName}' is not constructible. Ensure the event type is public and supported by FluentValidation.");

        IValidationContext context;

        try
        {
            context = (IValidationContext)constructor.Invoke([@event]);
        }
        catch (Exception exception)
        {
            throw new InvalidOperationException($"Failed to create ValidationContext for '{eventType.FullName}'.", exception);
        }

        var result = validator.Validate(context);

        if (!result.IsValid)
            throw new ValidationException(eventType, result);
    }

    private void RecordDecodeOutcome(string logicalRoute, string contentType, string status)
    {
        _metrics.DecodeCounter.Add(
            1,
            KeyValuePair.Create<string, object?>("logicalRoute", AsyncApiEventMetrics.NormalizeLabel(logicalRoute)),
            KeyValuePair.Create<string, object?>("contentType", AsyncApiEventMetrics.NormalizeLabel(EventCodecRegistry.NormalizeContentType(contentType))),
            KeyValuePair.Create<string, object?>("status", AsyncApiEventMetrics.NormalizeLabel(status)));
    }

    private void LogFailure(
        EventDeserializationRequest request,
        EventMetadata metadata,
        IEvent? @event,
        string reason,
        Exception? exception,
        LogLevel level = LogLevel.Error)
    {
        var eventCorrelationId = @event?.CorrelationId;
        var correlationId = string.IsNullOrWhiteSpace(eventCorrelationId)
            ? request.Headers.GetHeaderValue(headerNames.CorrelationId)
            : eventCorrelationId;

        _logger.Log(
            level,
            exception,
            "AsyncAPI event failure on logical route {LogicalRoute} (eventId: {EventId}, contractId: {ContractId} v{ContractVersion}, contentType: {ContentType}, correlationId: {CorrelationId}, traceparent: {TraceParent}) reason: {Reason}",
            request.LogicalRoute,
            @event?.EventId ?? Guid.Empty,
            metadata.SchemaId,
            metadata.SchemaVersion,
            metadata.ContentType,
            correlationId,
            request.Headers.GetHeaderValue(headerNames.TraceParent),
            reason);
    }

    private static string BuildUnknownSchemaReason(EventMetadata metadata) =>
        $"Schema '{metadata.SchemaId}' v{metadata.SchemaVersion} is not registered.";

}
