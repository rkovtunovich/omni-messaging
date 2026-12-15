using Microsoft.EntityFrameworkCore;

namespace Infrastructure.Messaging.Outbox;

/// <summary>
/// Abstraction for EF Core contexts that expose outbox message storage.
/// </summary>
public interface IOutboxDbContext
{
    /// <summary>
    /// Gets the outbox messages tracked by the context.
    /// </summary>
    DbSet<OutboxMessage> OutboxMessages { get; }

    /// <summary>
    /// Persists pending outbox changes.
    /// </summary>
    /// <param name="cancellationToken">Cancellation token used to abort the save operation.</param>
    /// <returns>The number of state entries written to the database.</returns>
    Task<int> SaveChangesAsync(CancellationToken cancellationToken = default);
}
