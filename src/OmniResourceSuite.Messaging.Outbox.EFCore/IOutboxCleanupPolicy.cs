using Microsoft.EntityFrameworkCore;

namespace Infrastructure.Messaging.Outbox;

/// <summary>
/// Evaluates the recovery authority for one explicitly registered outbox database.
/// Implementations must resolve generated owner/contract metadata, retention requirements,
/// retirement approvals and reconstruction evidence. Configuration alone cannot authorize cleanup.
/// No first-party implementation is registered until those gates are delivered.
/// </summary>
public interface IOutboxCleanupPolicy<TDbContext>
    where TDbContext : DbContext, IOutboxDbContext
{
    /// <summary>
    /// Returns a bounded, time-limited authorization, or null when any recovery prerequisite
    /// is missing, invalid or blocked. Evaluation is repeated for every cleanup cycle.
    /// </summary>
    ValueTask<OutboxCleanupAuthorization?> EvaluateAsync(
        DateTimeOffset observedAtUtc,
        CancellationToken cancellationToken = default);
}
