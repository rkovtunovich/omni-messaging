namespace Infrastructure.Messaging.Serialization;

/// <summary>
/// Base exception for failures that occur while encoding or decoding events through a codec.
/// </summary>
/// <param name="schemaId">Schema identifier or event descriptor associated with the codec operation.</param>
/// <param name="contentType">Content type used for the codec operation.</param>
/// <param name="message">Detailed message describing the codec failure.</param>
/// <param name="innerException">Original exception thrown by the codec, if available.</param>
public abstract class CodecException(string schemaId, string contentType, string message, Exception? innerException = null) : Exception(message, innerException)
{
    /// <summary>
    /// Schema identifier or descriptor resolved for the failing payload.
    /// </summary>
    public string SchemaId { get; } = schemaId;

    /// <summary>
    /// Content type used to select the codec that failed.
    /// </summary>
    public string ContentType { get; } = contentType;
}
