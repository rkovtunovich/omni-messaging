using Contracts.Events;

namespace Infrastructure.Messaging.Kafka;

public sealed class KafkaEventDispatchOptionsResolver(
    IOptions<KafkaSettings> settings) : IEventDispatchOptionsResolver
{
    public EventDispatchOptions? Resolve(string subscriptionKey, IEvent @event)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(subscriptionKey);
        ArgumentNullException.ThrowIfNull(@event);

        var kafkaSettings = settings.Value;
        var consumer = kafkaSettings.Consumers.SingleOrDefault(candidate =>
            string.Equals(candidate.Name, subscriptionKey, StringComparison.Ordinal));

        return consumer?
            .ResolveDispatchProfile(kafkaSettings.ConsumerDefaults)
            .Resolve(@event.SchemaId);
    }
}
