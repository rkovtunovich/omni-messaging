namespace Infrastructure.Messaging.Abstraction;

/// <summary>
/// Resolves a typed event into one encoded message and immutable transport binding snapshot.
/// </summary>
public interface IEventMessageFactory
{
    OutboundTransportMessage Create(IEvent @event);
}
