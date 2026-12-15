namespace Infrastructure.Messaging.Abstraction;

/// <summary>
/// Handles a single event type when dispatched from the messaging pipeline.
/// </summary>
public interface IEventHandler<in TEvent> where TEvent : class
{
    /// <summary>
    /// Processes the supplied event instance.
    /// </summary>
    /// <param name="event">The event to handle.</param>
    /// <param name="ct">Cancellation token used to abort processing.</param>
    /// <returns>A task that completes when the handler finishes.</returns>
    /// <remarks>
    /// Handlers may be invoked concurrently when parallel dispatch is enabled; implementations should be thread-safe.
    /// </remarks>
    Task HandleAsync(TEvent @event, CancellationToken ct = default);
}
