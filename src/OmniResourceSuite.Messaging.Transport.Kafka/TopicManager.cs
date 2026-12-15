using Confluent.Kafka.Admin;

namespace Infrastructure.Messaging.Kafka;

/// <summary>
/// Creates Kafka topics based on the generated topic catalog.
/// </summary>
public class TopicManager(
    IOptions<KafkaSettings> settings,
    KafkaClientConfigFactory configFactory,
    IKafkaTransportManifest transportManifest,
    ILogger<TopicManager> logger) : ITopicManager
{
    public async Task EnsureTopicsCreatedAsync(CancellationToken cancellationToken = default)
    {
        var adminConfig = await configFactory.CreateAdminClientConfigAsync(settings.Value, cancellationToken);

        using var adminClient = new AdminClientBuilder(adminConfig).Build();

        var topics = transportManifest.Topics.Values;
        var metadata = adminClient.GetMetadata(TimeSpan.FromSeconds(5));
        var availableBrokerCount = (short)Math.Max(1, metadata.Brokers.Count);
        var existingTopics = new HashSet<string>(metadata.Topics.Select(t => t.Topic));

        foreach (var descriptor in topics)
        {
            var topic = descriptor.Topic;

            if (cancellationToken.IsCancellationRequested)
            {
                logger.LogInformation("Topic creation cancelled.");
                return;
            }

            if (existingTopics.Contains(topic))
            {
                logger.LogInformation("Topic {Topic} already exists", topic);
                continue;
            }

            var partitions = descriptor.Partitions ?? 1;
            var requestedReplicationFactor = descriptor.Replicas ?? availableBrokerCount;
            var replicationFactor = Math.Min(requestedReplicationFactor, availableBrokerCount);

            if (descriptor.Replicas is { } replicas && replicas > availableBrokerCount)
            {
                logger.LogWarning(
                    "Requested replication factor {RequestedReplicationFactor} for topic {Topic} exceeds broker count {BrokerCount}. Using {ReplicationFactor} instead.",
                    replicas,
                    topic,
                    availableBrokerCount,
                    replicationFactor);
            }

            logger.LogInformation(
                "Creating topic {Topic} with {Partitions} partitions and replication factor {ReplicationFactor} (requested {RequestedReplicationFactor}, brokers {BrokerCount}).",
                topic,
                partitions,
                replicationFactor,
                descriptor.Replicas ?? replicationFactor,
                availableBrokerCount);
            try
            {
                await adminClient.CreateTopicsAsync([
                    new()
                    {
                        Name = topic,
                        ReplicationFactor = replicationFactor,
                        NumPartitions = partitions
                    }
                ]);
            }
            catch (CreateTopicsException e)
            {
                logger.LogError(
                    e,
                    "An error occurred creating topic {Topic} with replication factor {ReplicationFactor}: {Reason}",
                    topic,
                    replicationFactor,
                    e.Error.Reason);
            }
            catch (Exception e)
            {
                logger.LogError(
                    e,
                    "An error occurred creating topic {Topic} with replication factor {ReplicationFactor}: {Message}",
                    topic,
                    replicationFactor,
                    e.Message);
            }
        }
    }
}
