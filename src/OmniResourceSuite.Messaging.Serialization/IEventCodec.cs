using System.Text.Json;

namespace Infrastructure.Messaging.Serialization;

/// <summary>
/// Defines a codec that can decode event payloads for a specific content type.
/// </summary>
public interface IEventCodec
{
    /// <summary>
    /// Gets the content type (for example, <c>application/json</c>) the codec can decode.
    /// Implementations should return a normalized media type string that matches message metadata.
    /// </summary>
    string ContentType { get; }

    /// <summary>
    /// Decodes a raw payload into an instance of the specified event type.
    /// </summary>
    /// <param name="payload">The serialized event payload to decode.</param>
    /// <param name="eventType">The concrete event type expected after decoding.</param>
    /// <param name="serializerOptions">Serializer options that may influence decoding behavior.</param>
    /// <returns>An event instance created from the payload.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="eventType"/> is <see langword="null"/>.</exception>
    /// <exception cref="DecodeException">Thrown when the payload cannot be decoded to the requested type.</exception>
    object Decode(ReadOnlyMemory<byte> payload, Type eventType, JsonSerializerOptions serializerOptions);

    /// <summary>
    /// Reads transport headers and the encoded envelope to extract schema metadata before payload deserialization.
    /// </summary>
    /// <param name="headers">Transport headers containing metadata defined by the selected envelope profile.</param>
    /// <param name="payload">Serialized envelope or payload bytes.</param>
    /// <param name="serializerOptions">Serializer options that may influence probing behavior.</param>
    /// <returns>Extracted metadata required to route and decode the payload.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="headers"/> or <paramref name="serializerOptions"/> is <see langword="null"/>.</exception>
    /// <exception cref="UnknownSchemaException">Thrown when schema metadata cannot be resolved from headers or payload.</exception>
    EventMetadata ReadEnvelope(IReadOnlyDictionary<string, string?> headers, ReadOnlyMemory<byte> payload, JsonSerializerOptions serializerOptions);

    /// <summary>
    /// Encodes the supplied event into a transport payload using the codec's format.
    /// </summary>
    /// <param name="event">The event instance to serialize.</param>
    /// <param name="serializerOptions">Serializer options that may influence encoding behavior.</param>
    /// <returns>Serialized bytes ready for transport.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="event"/> or <paramref name="serializerOptions"/> is <see langword="null"/>.</exception>
    /// <exception cref="EncodeException">Thrown when the event cannot be encoded to the codec's content type.</exception>
    ReadOnlyMemory<byte> Encode(object @event, JsonSerializerOptions serializerOptions);

    /// <summary>
    /// Emits a full envelope with governed headers populated from <see cref="OutboundTransportMessage"/> metadata.
    /// </summary>
    /// <param name="outboundEvent">Outbound envelope containing payload and metadata.</param>
    /// <param name="serializerOptions">Serializer options that may influence envelope creation.</param>
    /// <returns>A new envelope with normalized profile headers aligned to the codec's content type.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="outboundEvent"/> or <paramref name="serializerOptions"/> is <see langword="null"/>.</exception>
    OutboundTransportMessage WriteEnvelope(
        OutboundTransportMessage outboundEvent,
        JsonSerializerOptions serializerOptions);
}
