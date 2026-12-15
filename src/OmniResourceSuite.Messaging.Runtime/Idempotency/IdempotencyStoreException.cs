namespace Infrastructure.Messaging.Idempotency.Abstractions;

/// <summary>
/// Represents failures when interacting with the idempotency store.
/// </summary>
public sealed class IdempotencyStoreException : Exception
{
    public IdempotencyStoreException(string message, Exception innerException)
        : base(message, innerException)
    {
    }
}
