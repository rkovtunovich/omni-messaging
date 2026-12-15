namespace Infrastructure.Messaging.Idempotency.Abstractions;

/// <summary>
/// Represents failures when interacting with the consumer retry-attempt store.
/// </summary>
public sealed class RetryAttemptStoreException : Exception
{
    public RetryAttemptStoreException(string message)
        : base(message)
    {
    }

    public RetryAttemptStoreException(string message, Exception innerException)
        : base(message, innerException)
    {
    }
}
