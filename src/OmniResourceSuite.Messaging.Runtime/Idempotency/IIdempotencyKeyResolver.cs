namespace Infrastructure.Messaging.Idempotency.Abstractions;

/// <summary>
/// Resolves idempotency tokens from message metadata and decoded events.
/// </summary>
public interface IIdempotencyKeyResolver
{
    /// <summary>
    /// Attempts to resolve an idempotency token for the provided consumer and message.
    /// </summary>
    /// <param name="consumerName">The consumer name or scope.</param>
    /// <param name="logicalRoute">The logical route name.</param>
    /// <param name="headers">The message headers.</param>
    /// <param name="decodedEvent">The decoded event payload, if available.</param>
    /// <returns>The idempotency token or <see langword="null"/> if none can be resolved.</returns>
    /// <exception cref="IdempotencyKeyResolutionException">
    /// The decoded event does not provide a usable value for the route's configured payload key.
    /// </exception>
    IdempotencyToken? TryResolve(
        string consumerName,
        string logicalRoute,
        IReadOnlyDictionary<string, string?> headers,
        object? decodedEvent);
}
