namespace Infrastructure.Messaging.Idempotency.Abstractions;

/// <summary>
/// No-op idempotency key resolver used when idempotency is disabled.
/// </summary>
public sealed class NullIdempotencyKeyResolver : IIdempotencyKeyResolver
{
    /// <inheritdoc />
    public IdempotencyToken? TryResolve(
        string consumerName,
        string logicalRoute,
        IReadOnlyDictionary<string, string?> headers,
        object? decodedEvent)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(consumerName);
        ArgumentException.ThrowIfNullOrWhiteSpace(logicalRoute);
        ArgumentNullException.ThrowIfNull(headers);

        return null;
    }
}
