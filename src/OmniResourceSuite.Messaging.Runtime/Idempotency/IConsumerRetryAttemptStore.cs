namespace Infrastructure.Messaging.Idempotency.Abstractions;

/// <summary>
/// Persists retry-budget attempts for transport deliveries.
/// </summary>
public interface IConsumerRetryAttemptStore
{
    /// <summary>
    /// Increments and returns the retry attempt for the provided transport record.
    /// </summary>
    /// <param name="key">The stable transport record key.</param>
    /// <param name="metadata">Diagnostic metadata for the attempt.</param>
    /// <param name="ct">The cancellation token.</param>
    /// <returns>The persisted retry attempt.</returns>
    Task<ConsumerRetryAttempt> IncrementAsync(
        ConsumerRetryAttemptKey key,
        ConsumerRetryAttemptMetadata metadata,
        CancellationToken ct);

    /// <summary>
    /// Clears retry-attempt state once the delivery is completed or finalized.
    /// </summary>
    /// <param name="key">The stable transport record key.</param>
    /// <param name="ct">The cancellation token.</param>
    /// <returns><see langword="true"/> when a persisted attempt row was cleared; otherwise <see langword="false"/>.</returns>
    Task<bool> ClearAsync(ConsumerRetryAttemptKey key, CancellationToken ct);
}
