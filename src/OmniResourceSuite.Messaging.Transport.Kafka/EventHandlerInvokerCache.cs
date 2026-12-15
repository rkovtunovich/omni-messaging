using Contracts.Events;
using Infrastructure.Messaging.Abstraction;

namespace Infrastructure.Messaging.Kafka;

/// <summary>
/// Default in-memory cache for compiled event handler invokers.
/// </summary>
public sealed class EventHandlerInvokerCache : IEventHandlerInvokerCache
{
    private readonly ConcurrentDictionary<(Type HandlerType, Type EventType), Func<object, IEvent, CancellationToken, Task>> _cache =
        new();

    public Func<object, IEvent, CancellationToken, Task> GetOrAdd(Type handlerType, Type eventType)
    {
        ArgumentNullException.ThrowIfNull(handlerType);
        ArgumentNullException.ThrowIfNull(eventType);

        return _cache.GetOrAdd((handlerType, eventType), CreateInvoker);
    }

    private static Func<object, IEvent, CancellationToken, Task> CreateInvoker((Type HandlerType, Type EventType) key)
    {
        var method = key.HandlerType
                           .GetMethods()
                           .Where(m =>
                               m.Name == nameof(IEventHandler<IEvent>.HandleAsync)
                               && m.ReturnType == typeof(Task)
                               && m.GetParameters() is [{ } eventParameter, { ParameterType: { } ctType }]
                               && ctType == typeof(CancellationToken)
                               && eventParameter.ParameterType.IsAssignableFrom(key.EventType))
                           .Select(m => new
                           {
                               Method = m,
                               m.GetParameters()[0].ParameterType,
                               Distance = GetDistance(key.EventType, m.GetParameters()[0].ParameterType)
                           })
                           .OrderBy(candidate => candidate.Distance)
                           .ThenBy(candidate => candidate.ParameterType.FullName, StringComparer.Ordinal)
                           .FirstOrDefault()?.Method
            ?? throw new InvalidOperationException($"Handler '{key.HandlerType.FullName}' does not expose HandleAsync.");

        var eventParameterType = method.GetParameters()[0].ParameterType;

        var handlerParameter = Expression.Parameter(typeof(object), "handler");
        var eventParameter = Expression.Parameter(typeof(IEvent), "event");
        var ctParameter = Expression.Parameter(typeof(CancellationToken), "ct");

        var castHandler = Expression.Convert(handlerParameter, key.HandlerType);
        var castEvent = Expression.Convert(eventParameter, eventParameterType);

        var call = Expression.Call(castHandler, method, castEvent, ctParameter);

        var lambda = Expression.Lambda<Func<object, IEvent, CancellationToken, Task>>(
            call,
            handlerParameter,
            eventParameter,
            ctParameter);

        return lambda.Compile();
    }

    private static int GetDistance(Type eventType, Type parameterType)
    {
        ArgumentNullException.ThrowIfNull(eventType);
        ArgumentNullException.ThrowIfNull(parameterType);

        if (!parameterType.IsAssignableFrom(eventType))       
            return int.MaxValue;
        
        if (parameterType.IsClass || parameterType.IsValueType)       
            return GetClassDistance(eventType, parameterType);
        
        return GetInterfaceDistance(eventType, parameterType);
    }

    private static int GetClassDistance(Type eventType, Type parameterType)
    {
        var distance = 0;
        var current = eventType;

        while (current is not null)
        {
            if (current == parameterType)           
                return distance;
            
            distance++;
            current = current.BaseType;
        }

        return int.MaxValue;
    }

    private static int GetInterfaceDistance(Type eventType, Type parameterType)
    {
        var visited = new HashSet<Type>();
        var queue = new Queue<(Type Type, int Distance)>();
        queue.Enqueue((eventType, 0));

        while (queue.Count > 0)
        {
            var (current, distance) = queue.Dequeue();

            if (!visited.Add(current))           
                continue;
            
            if (current == parameterType)           
                return distance;
            
            if (current.BaseType is not null)       
                queue.Enqueue((current.BaseType, distance + 1));
            
            foreach (var iface in current.GetInterfaces())          
                queue.Enqueue((iface, distance + 1));          
        }

        return int.MaxValue;
    }
}
