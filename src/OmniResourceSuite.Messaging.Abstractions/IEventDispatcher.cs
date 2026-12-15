using Contracts.Events;

namespace Infrastructure.Messaging.Abstraction;

/// <summary>
/// Dispatches events to registered handlers using configured concurrency and error semantics.
/// </summary>
public interface IEventDispatcher
{
    /// <summary>
    /// Dispatches the supplied event to matching handlers.
    /// </summary>
    /// <param name="event">The event to dispatch.</param>
    /// <param name="ct">Cancellation token used to abort dispatching.</param>
    /// <param name="options">Optional overrides for handler concurrency and parallelism.</param>
    /// <returns>A task that completes when all handler work has finished.</returns>
    /// <remarks>
    /// Implementations may execute handlers in parallel when configured and should propagate handler failures to callers.
    /// </remarks>
    Task DispatchAsync(IEvent @event, CancellationToken ct = default, EventDispatchOptions? options = null);
}
