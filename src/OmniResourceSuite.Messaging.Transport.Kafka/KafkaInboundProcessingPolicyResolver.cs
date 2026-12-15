namespace Infrastructure.Messaging.Kafka;

public sealed class KafkaInboundProcessingPolicyResolver(
    IOptions<KafkaSettings> settings) : IInboundProcessingPolicyResolver
{
    public InboundProcessingPolicy Resolve(string subscriptionKey)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(subscriptionKey);

        var kafkaSettings = settings.Value;
        var consumer = kafkaSettings.Consumers.SingleOrDefault(candidate =>
            string.Equals(candidate.Name, subscriptionKey, StringComparison.Ordinal));
        var maximumAttempts = consumer?.MaxProcessingAttempts
            ?? kafkaSettings.ConsumerDefaults.MaxProcessingAttempts;

        return new InboundProcessingPolicy(
            Math.Max(1, maximumAttempts),
            TimeSpan.FromSeconds(1))
        {
            RetryDelayFactory = KafkaRetryDelay.Calculate
        };
    }
}
