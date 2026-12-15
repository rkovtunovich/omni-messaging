namespace Infrastructure.Messaging.Idempotency.Abstractions;

/// <summary>
/// Defines persistence operations for consumer idempotency claims.
/// </summary>
public interface IConsumerIdempotencyStore
{
    /// <summary>
    /// Attempts to claim the provided idempotency token.
    /// </summary>
    /// <param name="token">The idempotency token to claim.</param>
    /// <param name="ownerId">The process-level owner identifier.</param>
    /// <param name="options">The idempotency options for the current consumer.</param>
    /// <param name="ct">The cancellation token.</param>
    /// <returns>The claim result.</returns>
    Task<IdempotencyClaim> TryClaimAsync(
        IdempotencyToken token,
        string ownerId,
        IdempotencyOptions options,
        CancellationToken ct);

    /// <summary>
    /// Marks a claimed record as completed.
    /// </summary>
    /// <param name="recordId">The record identifier.</param>
    /// <param name="ownerId">The process-level owner identifier.</param>
    /// <param name="ct">The cancellation token.</param>
    Task MarkCompletedAsync(Guid recordId, string ownerId, CancellationToken ct);

    /// <summary>
    /// Marks a claimed record as failed.
    /// </summary>
    /// <param name="recordId">The record identifier.</param>
    /// <param name="ownerId">The process-level owner identifier.</param>
    /// <param name="reason">The failure reason.</param>
    /// <param name="ct">The cancellation token.</param>
    Task MarkFailedAsync(Guid recordId, string ownerId, string reason, CancellationToken ct);
}
