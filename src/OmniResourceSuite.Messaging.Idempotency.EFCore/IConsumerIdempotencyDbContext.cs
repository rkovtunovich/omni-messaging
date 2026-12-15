using Microsoft.EntityFrameworkCore;

namespace Infrastructure.Messaging.Idempotency;

/// <summary>
/// Abstraction for EF Core contexts that store consumer idempotency records.
/// </summary>
public interface IConsumerIdempotencyDbContext
{
    /// <summary>
    /// Gets the processed message set for idempotency tracking.
    /// </summary>
    DbSet<ProcessedMessageEntity> ProcessedMessages { get; }

    /// <summary>
    /// Persists pending idempotency changes.
    /// </summary>
    /// <param name="cancellationToken">Cancellation token used to abort the save operation.</param>
    /// <returns>The number of state entries written to the database.</returns>
    Task<int> SaveChangesAsync(CancellationToken cancellationToken = default);
}
