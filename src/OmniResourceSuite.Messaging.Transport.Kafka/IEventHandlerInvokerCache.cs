using Contracts.Events;
using Infrastructure.Messaging.Abstraction;

namespace Infrastructure.Messaging.Kafka;

/// <summary>
/// Caches compiled handler invokers for event dispatching.
/// </summary>
public interface IEventHandlerInvokerCache
{
    /// <summary>
    /// Gets or creates a delegate that invokes the handler for the specified event type.
    /// </summary>
    /// <param name="handlerType">The handler implementation type.</param>
    /// <param name="eventType">The event type handled.</param>
    /// <returns>A delegate that invokes the handler.</returns>
    Func<object, IEvent, CancellationToken, Task> GetOrAdd(Type handlerType, Type eventType);
}
