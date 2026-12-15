namespace Infrastructure.Messaging.Kafka;

public sealed class KafkaConsumerIdempotencyOptionsResolver(
    IOptions<KafkaSettings> settings,
    IOptions<IdempotencyOptions> defaults) : IConsumerIdempotencyOptionsResolver
{
    public IdempotencyOptions Resolve(string subscriptionKey)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(subscriptionKey);
        var consumer = settings.Value.Consumers.SingleOrDefault(candidate =>
            string.Equals(candidate.Name, subscriptionKey, StringComparison.Ordinal));
        return consumer?.ResolveIdempotencyOptions(defaults.Value) ?? defaults.Value;
    }
}
