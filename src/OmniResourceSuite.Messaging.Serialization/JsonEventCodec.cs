using System.Text.Json;
using Contracts.Events;
using Infrastructure.Messaging.Runtime.Envelopes;

namespace Infrastructure.Messaging.Serialization;

/// <summary>
/// Event codec for JSON payloads using AsyncAPI-generated contracts.
/// </summary>
public sealed class JsonEventCodec(
    EventEnvelopeProfile envelopeProfile,
    IEventPayloadMetadataProbe? payloadMetadataProbe = null) : IEventCodec
{
    private static readonly IEventPayloadMetadataProbe DefaultPayloadMetadataProbe =
        new JsonEventPayloadMetadataProbe();
    private readonly EventEnvelopeHeaderNames headerNames =
        (envelopeProfile ?? throw new ArgumentNullException(nameof(envelopeProfile))).Headers;

    public string ContentType => "application/json";

    public EventMetadata ReadEnvelope(IReadOnlyDictionary<string, string?> headers, ReadOnlyMemory<byte> payload, JsonSerializerOptions serializerOptions)
    {
        ArgumentNullException.ThrowIfNull(headers);
        ArgumentNullException.ThrowIfNull(serializerOptions);

        var contentType = headers.GetHeaderValue(headerNames.ContentType) ?? ContentType;
        var schemaId = headers.GetHeaderValue(headerNames.SchemaId);
        var schemaVersion = headers.GetHeaderValue(headerNames.SchemaVersion).ToSchemaVersion();

        var metadataProbe = payloadMetadataProbe ?? DefaultPayloadMetadataProbe;
        if ((string.IsNullOrWhiteSpace(schemaId) || schemaVersion is null)
            && metadataProbe.TryProbe(payload, out var probedSchemaId, out var probedVersion))
        {
            schemaId ??= probedSchemaId;
            schemaVersion ??= probedVersion;
        }

        if (string.IsNullOrWhiteSpace(schemaId) || schemaVersion is null)
            throw new UnknownSchemaException(schemaId, schemaVersion, "Schema metadata could not be resolved from headers or payload.");

        return new EventMetadata(schemaId, schemaVersion.Value, EventCodecRegistry.NormalizeContentType(contentType));
    }

    public object Decode(ReadOnlyMemory<byte> payload, Type eventType, JsonSerializerOptions serializerOptions)
    {
        ArgumentNullException.ThrowIfNull(eventType);
        ArgumentNullException.ThrowIfNull(serializerOptions);

        var eventTypeName = eventType.FullName ?? eventType.Name;

        if (!typeof(IEvent).IsAssignableFrom(eventType))
            throw new DecodeException(eventTypeName, ContentType, $"Type '{eventTypeName}' must implement {nameof(IEvent)} to be deserialized.");

        try
        {
            var deserialized = JsonSerializer.Deserialize(payload.Span, eventType, serializerOptions);
            return deserialized is null
                ? throw new DecodeException(eventTypeName, ContentType, "JSON codec returned null instance.")
                : deserialized;
        }
        catch (JsonException exception)
        {
            throw new DecodeException(eventTypeName, ContentType, "JSON decoding failed.", exception);
        }
    }

    public ReadOnlyMemory<byte> Encode(object @event, JsonSerializerOptions serializerOptions)
    {
        ArgumentNullException.ThrowIfNull(@event);
        ArgumentNullException.ThrowIfNull(serializerOptions);

        var eventTypeName = @event.GetType().FullName ?? @event.GetType().Name;

        try
        {
            return JsonSerializer.SerializeToUtf8Bytes(@event, @event.GetType(), serializerOptions);
        }
        catch (JsonException exception)
        {
            throw new EncodeException(eventTypeName, ContentType, "JSON encoding failed.", exception);
        }
        catch (NotSupportedException exception)
        {
            throw new EncodeException(eventTypeName, ContentType, "JSON encoding failed.", exception);
        }
    }

    public OutboundTransportMessage WriteEnvelope(
        OutboundTransportMessage outboundEvent,
        JsonSerializerOptions serializerOptions)
    {
        ArgumentNullException.ThrowIfNull(outboundEvent);
        ArgumentNullException.ThrowIfNull(serializerOptions);

        return outboundEvent.WithNormalizedEnvelope(headerNames);
    }
}
