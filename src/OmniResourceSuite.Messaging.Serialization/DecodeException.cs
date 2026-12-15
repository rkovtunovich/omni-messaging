namespace Infrastructure.Messaging.Serialization;

/// <summary>
/// Exception thrown when a registered codec fails to decode an event payload.
/// </summary>
/// <remarks>
/// Includes the schema identifier and content type used for the attempted decode to simplify
/// troubleshooting of malformed payloads or codec bugs. Treat this as a deterministic payload failure
/// (dead-letter or surface internally) rather than retrying unless the codec itself is being updated.
/// </remarks>
/// <remarks>
/// Initializes a new instance of the <see cref="DecodeException"/> class.
/// </remarks>
/// <param name="schemaId">Schema identifier associated with the payload being decoded.</param>
/// <param name="contentType">Codec content type requested for decoding.</param>
/// <param name="message">Detailed message describing the decode failure.</param>
/// <param name="innerException">Original exception thrown by the codec, if available.</param>
public sealed class DecodeException(string schemaId, string contentType, string message, Exception? innerException = null) : CodecException(schemaId, contentType, message, innerException);
