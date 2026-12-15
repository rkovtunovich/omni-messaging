namespace Infrastructure.Messaging.Serialization;

/// <summary>
/// Resolves <see cref="IEventCodec"/> instances by content type so that callers can decode payloads
/// with the correct codec for a message.
/// </summary>
public interface IEventCodecRegistry
{
    /// <summary>
    /// Attempts to locate a registered <see cref="IEventCodec"/> for the given content type.
    /// </summary>
    /// <param name="contentType">The content type (typically a MIME type) advertised by the message.</param>
    /// <param name="codec">When found, the codec capable of decoding the payload for the specified content type; otherwise <see langword="null"/>.</param>
    /// <returns><see langword="true"/> when a matching codec is registered; otherwise <see langword="false"/>.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="contentType"/> is <see langword="null"/>.</exception>
    bool TryResolve(string contentType, out IEventCodec? codec);
}
