namespace Infrastructure.Messaging.Abstraction;

/// <summary>
/// Publishes outbound integration events to the configured messaging transport.
/// </summary>
/// <remarks>
/// Implementations should be thread-safe. Serialization and transport exceptions are surfaced to callers.
/// </remarks>
public interface IEventPublisher
{
    /// <summary>
    /// Serializes and publishes the supplied event using its registered transport binding.
    /// </summary>
    /// <typeparam name="TEvent">The concrete event type to publish.</typeparam>
    /// <param name="event">The event instance to publish.</param>
    /// <param name="ct">Cancellation token for aborting the publish operation.</param>
    /// <exception cref="OperationCanceledException">Thrown when cancellation is requested via <paramref name="ct"/>.</exception>
    Task PublishAsync<TEvent>(
        TEvent @event,
        CancellationToken ct = default) where TEvent : IEvent;
}
