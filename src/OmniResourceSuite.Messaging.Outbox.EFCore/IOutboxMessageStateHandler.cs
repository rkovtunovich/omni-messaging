using Microsoft.EntityFrameworkCore;

namespace Infrastructure.Messaging.Outbox;

/// <summary>
/// Observes persisted outbox state transitions for a specific outbox-backed DbContext.
/// </summary>
/// <typeparam name="TDbContext">The outbox DbContext type.</typeparam>
public interface IOutboxMessageStateHandler<in TDbContext>
    where TDbContext : DbContext, IOutboxDbContext
{
    /// <summary>
    /// Handles a state transition that will be saved with the current outbox dispatch unit of work.
    /// </summary>
    /// <param name="dbContext">The DbContext that owns the outbox message.</param>
    /// <param name="message">The outbox message after the state transition has been applied.</param>
    /// <param name="cancellationToken">Cancellation token used to abort the transition handling.</param>
    /// <returns>A task that completes when the transition side effect has been staged.</returns>
    Task HandleStateChangedAsync(
        TDbContext dbContext,
        OutboxMessage message,
        CancellationToken cancellationToken = default);
}
