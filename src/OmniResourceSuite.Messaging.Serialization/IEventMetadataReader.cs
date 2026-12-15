namespace Infrastructure.Messaging.Serialization;

/// <summary>
/// Extracts schema metadata for an event payload using headers and optional payload probing so that downstream
/// deserializers can resolve codecs and schemas.
/// </summary>
public interface IEventMetadataReader
{
    /// <summary>
    /// Reads schema-related metadata for the supplied deserialization request.
    /// </summary>
    /// <param name="request">The deserialization request containing headers, payload, and topic configuration.</param>
    /// <returns>Resolved metadata including schema identifier, version, and content type.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="request"/> is <see langword="null"/>.</exception>
    /// <exception cref="UnknownSchemaException">Thrown when metadata cannot be determined from headers or payload probing.</exception>
    EventMetadata Read(EventDeserializationRequest request);
}
