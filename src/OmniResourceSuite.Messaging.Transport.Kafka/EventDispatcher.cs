using Contracts.Events;
using Infrastructure.Messaging.Abstraction;
using Microsoft.Extensions.DependencyInjection;

namespace Infrastructure.Messaging.Kafka;

/// <summary>
/// Dispatches events to registered handlers with optional parallelism.
/// </summary>
public class EventDispatcher(
    IServiceProvider serviceProvider,
    ILogger<EventDispatcher> logger,
    IAsyncPolicy retry,
    IEventHandlerInvokerCache invokerCache) : IEventDispatcher
{
    public async Task DispatchAsync(IEvent @event, CancellationToken ct = default, EventDispatchOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(@event);

        var eventType = @event.GetType();
        var handlerType = typeof(IEventHandler<>).MakeGenericType(eventType);

        await using var discoveryScope = serviceProvider.CreateAsyncScope();
        var handlerCount = discoveryScope.ServiceProvider.GetServices(handlerType).Count();

        if (handlerCount is 0)
        {
            logger.LogWarning("No handlers registered for event {EventType}", @event.EventType ?? eventType.Name);
            return;
        }

        var dispatchOptions = (options ?? EventDispatchOptions.Sequential).Normalize();
        var parallelize = dispatchOptions.ParallelHandlersEnabled
            && dispatchOptions.MaxDegreeOfParallelism > 1
            && handlerCount > 1;

        if (!parallelize)
        {
            await using var scope = serviceProvider.CreateAsyncScope();
            var handlers = scope.ServiceProvider.GetServices(handlerType).ToArray();
            foreach (var handler in handlers)
            {
                var handlerInstance = handler ?? throw new InvalidOperationException("Resolved handler instance was null.");
                var invoker = invokerCache.GetOrAdd(handlerInstance.GetType(), eventType);
                logger.LogDebug("Handling event: {EventType}, id {EventId}", eventType.Name, @event.EventId);

                await retry.ExecuteAsync(token => invoker(handlerInstance, @event, token), ct);
            }

            return;
        }

        var maxDegree = Math.Min(dispatchOptions.MaxDegreeOfParallelism, handlerCount);
        await Parallel.ForEachAsync(
            Enumerable.Range(0, handlerCount),
            new ParallelOptions
            {
                MaxDegreeOfParallelism = maxDegree,
                CancellationToken = ct
            },
            async (handlerIndex, token) =>
            {
                await using var scope = serviceProvider.CreateAsyncScope();
                var handlers = scope.ServiceProvider.GetServices(handlerType).ToArray();
                if (handlerIndex >= handlers.Length)
                    return;

                var handlerInstance = handlers[handlerIndex]
                    ?? throw new InvalidOperationException("Resolved handler instance was null.");
                var invoker = invokerCache.GetOrAdd(handlerInstance.GetType(), eventType);
                logger.LogDebug("Handling event: {EventType}, id {EventId}", eventType.Name, @event.EventId);

                await retry.ExecuteAsync(innerToken => invoker(handlerInstance, @event, innerToken), token);
            });
    }
}
