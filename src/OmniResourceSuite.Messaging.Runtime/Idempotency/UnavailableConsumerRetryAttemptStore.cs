namespace Infrastructure.Messaging.Idempotency.Abstractions;

/// <summary>
/// Fail-closed retry-attempt store used until a durable implementation is registered.
/// </summary>
public sealed class UnavailableConsumerRetryAttemptStore : IConsumerRetryAttemptStore
{
    /// <inheritdoc />
    public Task<ConsumerRetryAttempt> IncrementAsync(
        ConsumerRetryAttemptKey key,
        ConsumerRetryAttemptMetadata metadata,
        CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(key);
        ArgumentNullException.ThrowIfNull(metadata);

        throw new RetryAttemptStoreException(
            "Consumer retry-attempt storage is not registered. Register AddConsumerIdempotency<TDbContext>() to enforce retry budgets across restarts.");
    }

    /// <inheritdoc />
    public Task<bool> ClearAsync(ConsumerRetryAttemptKey key, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(key);
        return Task.FromResult(false);
    }
}
