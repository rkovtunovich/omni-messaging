using System.Text.Json;
using Contracts.Events;

namespace Infrastructure.Messaging.Serialization;

/// <summary>
/// Deserializes event payloads from a schema registry aware pipeline that enforces topic codec policies,
/// resolves schemas, and validates the resulting event instances.
/// </summary>
public interface IEventDeserializer
{
    /// <summary>
    /// Deserializes the specified payload into a concrete <see cref="IEvent"/>, enforcing topic codec policies and validators.
    /// </summary>
    /// <param name="request">The deserialization request containing payload bytes, headers, schema registry data, and topic descriptor.</param>
    /// <returns>The fully deserialized and validated event instance.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="request"/> is <see langword="null"/>.</exception>
    /// <exception cref="UnknownSchemaException">Thrown when schema metadata cannot be resolved.</exception>
    /// <exception cref="CodecNotSupportedException">Thrown when the requested content type is not registered.</exception>
    /// <exception cref="DecodeException">Thrown when payload decoding fails for the resolved codec.</exception>
    /// <exception cref="ValidationException">Thrown when a registered validator reports failures for the decoded event.</exception>
    IEvent Deserialize(EventDeserializationRequest request);

    /// <summary>
    /// Legacy overload that is no longer supported; prefer <see cref="Deserialize(EventDeserializationRequest)"/>.
    /// </summary>
    /// <param name="document">The JSON payload to deserialize.</param>
    /// <returns>Always throws to indicate the method is obsolete.</returns>
    /// <exception cref="NotSupportedException">Always thrown to direct callers to <see cref="Deserialize(EventDeserializationRequest)"/>.</exception>
    [Obsolete("Use Deserialize(EventDeserializationRequest request) instead.")]
    IEvent Deserialize(JsonDocument document)
        => throw new NotSupportedException("Deserialize(JsonDocument) is deprecated. Use Deserialize(EventDeserializationRequest) instead.");
}
