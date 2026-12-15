using Contracts.Events;

namespace Infrastructure.Messaging.Abstraction;

/// <summary>
/// Resolves handler dispatch behavior without exposing transport configuration to the processing pipeline.
/// </summary>
public interface IEventDispatchOptionsResolver
{
    EventDispatchOptions? Resolve(string subscriptionKey, IEvent @event);
}
