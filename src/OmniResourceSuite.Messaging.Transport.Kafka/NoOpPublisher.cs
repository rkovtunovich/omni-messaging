namespace Infrastructure.Messaging.Kafka;

/// <summary>
/// No-op event publisher used when messaging is disabled.
/// </summary>
public sealed class NoOpPublisher : IEventPublisher
{
    public Task PublishAsync<TEvent>(TEvent @event, CancellationToken ct = default)
        where TEvent : IEvent => Task.CompletedTask;
}
