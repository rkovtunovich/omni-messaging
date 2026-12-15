namespace Infrastructure.Messaging.Abstraction;

/// <summary>
/// Stages typed integration events in the caller's database transaction.
/// </summary>
public interface IEventOutbox
{
    Task EnqueueAsync<TEvent>(
        TEvent @event,
        CancellationToken ct = default) where TEvent : IEvent;
}
