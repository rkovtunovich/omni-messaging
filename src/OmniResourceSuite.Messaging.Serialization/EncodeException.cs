namespace Infrastructure.Messaging.Serialization;

/// <summary>
/// Exception thrown when a registered codec fails to encode an event payload.
/// </summary>
/// <param name="schemaId">Schema identifier or event descriptor associated with the payload being encoded.</param>
/// <param name="contentType">Content type requested for encoding.</param>
/// <param name="message">Detailed message describing the encode failure.</param>
/// <param name="innerException">Original exception thrown by the codec, if available.</param>
public sealed class EncodeException(string schemaId, string contentType, string message, Exception? innerException = null) : CodecException(schemaId, contentType, message, innerException);
