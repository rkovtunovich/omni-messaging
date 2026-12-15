using Contracts.Events;

namespace Infrastructure.Messaging.Runtime.Processing;

public sealed class DefaultEventDispatchOptionsResolver : IEventDispatchOptionsResolver
{
    public EventDispatchOptions? Resolve(string subscriptionKey, IEvent @event)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(subscriptionKey);
        ArgumentNullException.ThrowIfNull(@event);

        return null;
    }
}
