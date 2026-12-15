using Contracts.Events;
using Infrastructure.Messaging.Abstraction;

namespace Infrastructure.Messaging.Outbox;

public sealed class NullEventOutbox : IEventOutbox
{
    public Task EnqueueAsync<TEvent>(TEvent @event, CancellationToken ct = default)
        where TEvent : IEvent => Task.CompletedTask;
}
