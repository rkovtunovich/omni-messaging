using System.Text.Json;
using System.Text.Json.Serialization;
using Contracts.Events;
using Infrastructure.Messaging.Runtime.Envelopes;
using MessagePack;
using MessagePack.Resolvers;

namespace Infrastructure.Messaging.Serialization;

/// <summary>
/// Event codec for MessagePack payloads using attribute-driven contracts generated from AsyncAPI field identifiers.
/// </summary>
public sealed class MessagePackEventCodec(EventEnvelopeProfile envelopeProfile) : IEventCodec
{
    private static readonly MessagePackSerializerOptions BaseSerializerOptions = MessagePackSerializerOptions.Standard
        // Keep UntrustedData to mitigate resource-exhaustion attacks when decoding untrusted payloads.
        .WithSecurity(MessagePackSecurity.UntrustedData)
        // Attribute-only resolver: contractless is intentionally disabled to ensure manifest-governed field IDs are respected.
        // Types missing MessagePack attributes will fail to deserialize, so contracts must be generated with field-id annotations.
        .WithResolver(CompositeResolver.Create(StandardResolverAllowPrivate.Instance));
    private readonly EventEnvelopeHeaderNames headerNames =
        (envelopeProfile ?? throw new ArgumentNullException(nameof(envelopeProfile))).Headers;

    public string ContentType => "application/x-msgpack";

    public EventMetadata ReadEnvelope(IReadOnlyDictionary<string, string?> headers, ReadOnlyMemory<byte> payload, JsonSerializerOptions serializerOptions)
    {
        ArgumentNullException.ThrowIfNull(headers);
        ArgumentNullException.ThrowIfNull(serializerOptions);

        var schemaId = headers.GetHeaderValue(headerNames.SchemaId);
        var schemaVersion = headers.GetHeaderValue(headerNames.SchemaVersion).ToSchemaVersion();
        var contentType = headers.GetHeaderValue(headerNames.ContentType) ?? ContentType;

        if (string.IsNullOrWhiteSpace(schemaId) || schemaVersion is null)
            throw new UnknownSchemaException(schemaId, schemaVersion, "Schema metadata could not be resolved from headers.");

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
            var deserialized = MessagePackSerializer.Deserialize(eventType, payload, BuildOptions(serializerOptions));
            return deserialized is null
                ? throw new DecodeException(eventTypeName, ContentType, "MessagePack codec returned null instance.")
                : deserialized;
        }
        catch (MessagePackSerializationException exception)
        {
            throw new DecodeException(eventTypeName, ContentType, "MessagePack decoding failed.", exception);
        }
    }

    public ReadOnlyMemory<byte> Encode(object @event, JsonSerializerOptions serializerOptions)
    {
        ArgumentNullException.ThrowIfNull(@event);
        ArgumentNullException.ThrowIfNull(serializerOptions);

        try
        {
            return MessagePackSerializer.Serialize(@event.GetType(), @event, BuildOptions(serializerOptions));
        }
        catch (Exception exception)
        {
            throw new EncodeException(@event.GetType().FullName ?? @event.GetType().Name, ContentType, "MessagePack encoding failed.", exception);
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

    private static MessagePackSerializerOptions BuildOptions(JsonSerializerOptions serializerOptions)
    {
        if (serializerOptions.DefaultIgnoreCondition is JsonIgnoreCondition.WhenWritingDefault or JsonIgnoreCondition.WhenWritingNull)
            // MessagePack v2.x does not expose an option to omit null values at runtime; fall back to base options.
            return BaseSerializerOptions;

        return BaseSerializerOptions;
    }

}
