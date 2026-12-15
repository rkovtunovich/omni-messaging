namespace Infrastructure.Messaging.Kafka.HealthChecks;

public interface IKafkaClusterReadinessProbe
{
    Task<KafkaClusterReadinessProbeResult> ProbeAsync(
        KafkaSettings settings,
        TimeSpan requestTimeout,
        CancellationToken cancellationToken = default);
}

public sealed record KafkaClusterReadinessProbeResult(int BrokerCount, int TopicCount);

public sealed class KafkaClusterReadinessProbe(KafkaClientConfigFactory configFactory) : IKafkaClusterReadinessProbe
{
    public async Task<KafkaClusterReadinessProbeResult> ProbeAsync(
        KafkaSettings settings,
        TimeSpan requestTimeout,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(settings);

        cancellationToken.ThrowIfCancellationRequested();

        using var admin = new AdminClientBuilder(await configFactory.CreateAdminClientConfigAsync(settings, cancellationToken)).Build();
        var metadata = admin.GetMetadata(requestTimeout);

        cancellationToken.ThrowIfCancellationRequested();

        return new KafkaClusterReadinessProbeResult(
            metadata.Brokers.Count,
            metadata.Topics.Count);
    }
}
