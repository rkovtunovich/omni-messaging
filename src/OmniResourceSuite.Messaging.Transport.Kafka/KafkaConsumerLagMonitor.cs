using Confluent.Kafka.Admin;
using Microsoft.Extensions.Hosting;

namespace Infrastructure.Messaging.Kafka;

/// <summary>
/// Background service that polls Kafka to compute consumer lag snapshots.
/// </summary>
public sealed class KafkaConsumerLagMonitor(
    IOptions<KafkaSettings> kafkaOptions,
    IKafkaAdminClientFactory adminClientFactory,
    KafkaConsumerLagMetrics metrics,
    KafkaConsumerLagStore store,
    TimeProvider timeProvider,
    IKafkaTransportManifest transportManifest,
    ILogger<KafkaConsumerLagMonitor> logger) : BackgroundService
{
    private readonly KafkaSettings _kafkaSettings = kafkaOptions.Value;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _ = metrics;

        var monitoring = _kafkaSettings.Monitoring;
        if (!monitoring.Enabled)
        {
            logger.LogInformation("Kafka consumer lag monitoring is disabled.");
            return;
        }

        if (string.IsNullOrWhiteSpace(_kafkaSettings.BootstrapServers))
        {
            logger.LogWarning("Kafka consumer lag monitoring skipped because BootstrapServers is not configured.");
            return;
        }

        var groupTopics = ResolveGroupTopics(_kafkaSettings);
        if (groupTopics.Count is 0)
        {
            logger.LogInformation("Kafka consumer lag monitoring skipped; no consumer groups configured.");
            return;
        }

        var pollInterval = monitoring.PollInterval > TimeSpan.Zero
            ? monitoring.PollInterval
            : TimeSpan.FromSeconds(30);
        var requestTimeout = monitoring.RequestTimeout > TimeSpan.Zero
            ? monitoring.RequestTimeout
            : TimeSpan.FromSeconds(10);

        using var adminClient = await adminClientFactory.CreateAsync(_kafkaSettings, stoppingToken);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await PollOnceAsync(adminClient, groupTopics, requestTimeout, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                logger.LogWarning(ex, "Kafka consumer lag polling failed.");
            }

            try
            {
                await Task.Delay(pollInterval, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
        }
    }

    internal async Task<bool> PollOnceAsync(IKafkaAdminClient adminClient, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(adminClient);

        var groupTopics = ResolveGroupTopics(_kafkaSettings);
        if (groupTopics.Count is 0)
            return false;

        var requestTimeout = _kafkaSettings.Monitoring.RequestTimeout > TimeSpan.Zero
            ? _kafkaSettings.Monitoring.RequestTimeout
            : TimeSpan.FromSeconds(10);
        await PollOnceAsync(adminClient, groupTopics, requestTimeout, ct);
        return true;
    }

    private async Task PollOnceAsync(
        IKafkaAdminClient adminClient,
        IReadOnlyDictionary<string, IReadOnlyCollection<string>> groupTopics,
        TimeSpan requestTimeout,
        CancellationToken ct)
    {
        var snapshot = await CollectSnapshotAsync(adminClient, groupTopics, requestTimeout, ct);
        store.Update(snapshot);
    }

    private async Task<KafkaConsumerLagSnapshot> CollectSnapshotAsync(
        IKafkaAdminClient adminClient,
        IReadOnlyDictionary<string, IReadOnlyCollection<string>> groupTopics,
        TimeSpan requestTimeout,
        CancellationToken ct)
    {
        var lagEntries = new List<KafkaConsumerLagEntry>();
        var backlogEntries = new List<KafkaConsumerBacklogEntry>();

        foreach (var (groupId, topics) in groupTopics)
        {
            if (topics.Count is 0)
                continue;

            var topicPartitions = await ResolveTopicPartitionsAsync(adminClient, topics, requestTimeout, ct);
            if (topicPartitions.Count is 0)
                continue;

            var groupOffsets = await FetchGroupOffsetsAsync(adminClient, groupId, topicPartitions, requestTimeout, ct);
            if (groupOffsets is null)
                continue;

            var endOffsets = await FetchEndOffsetsAsync(adminClient, topicPartitions, requestTimeout, ct);
            var totalBacklog = 0L;
            var lagByTopic = new Dictionary<string, long>(StringComparer.Ordinal);

            foreach (var partitionOffset in groupOffsets)
            {
                if (partitionOffset.Error.IsError)
                {
                    logger.LogWarning(
                        "Kafka lag monitoring encountered offset error for group {GroupId} on {Topic} partition {Partition}: {Reason}",
                        groupId,
                        partitionOffset.Topic,
                        partitionOffset.Partition.Value,
                        partitionOffset.Error.Reason);
                    continue;
                }

                var topicPartition = partitionOffset.TopicPartition;
                if (!endOffsets.TryGetValue(topicPartition, out var endOffset))
                    continue;

                var committed = NormalizeCommittedOffset(partitionOffset.Offset);
                var lag = Math.Max(0, endOffset - committed);

                totalBacklog += lag;

                if (!lagByTopic.TryAdd(topicPartition.Topic, lag))
                    lagByTopic[topicPartition.Topic] += lag;
            }

            foreach (var (topic, lag) in lagByTopic)
                lagEntries.Add(new KafkaConsumerLagEntry(groupId, topic, lag));

            backlogEntries.Add(new KafkaConsumerBacklogEntry(groupId, totalBacklog));
        }

        var capturedAt = timeProvider.GetUtcNow();
        return new KafkaConsumerLagSnapshot(lagEntries, backlogEntries, capturedAt);
    }

    private static long NormalizeCommittedOffset(Offset offset)
    {
        return offset == Offset.Unset || offset.Value < 0
            ? 0
            : Math.Max(0, offset.Value);
    }

    private IReadOnlyDictionary<string, IReadOnlyCollection<string>> ResolveGroupTopics(KafkaSettings settings)
    {
        var topicsByGroup = new Dictionary<string, HashSet<string>>(StringComparer.OrdinalIgnoreCase);

        foreach (var consumer in settings.Consumers)
        {
            if (string.IsNullOrWhiteSpace(consumer.GroupId))
                continue;

            if (consumer.SchemaIds is not { Count: > 0 })
                continue;

            foreach (var schemaId in consumer.SchemaIds.Distinct(StringComparer.OrdinalIgnoreCase))
            {
                if (!transportManifest.SchemaDestinations.TryGetValue(schemaId, out var topic))
                {
                    logger.LogWarning(
                        "Kafka lag monitoring skipped unknown schemaId {SchemaId} for consumer {Consumer}.",
                        schemaId,
                        consumer.Name);
                    continue;
                }

                if (!transportManifest.Topics.ContainsKey(topic))
                {
                    logger.LogWarning(
                        "Kafka lag monitoring skipped topic {Topic} because it is not in TopicCatalog.",
                        topic);
                    continue;
                }

                if (!topicsByGroup.TryGetValue(consumer.GroupId, out var groupTopics))
                {
                    groupTopics = new HashSet<string>(StringComparer.Ordinal);
                    topicsByGroup[consumer.GroupId] = groupTopics;
                }

                groupTopics.Add(topic);
            }
        }

        return topicsByGroup.ToDictionary(
            entry => entry.Key,
            entry => (IReadOnlyCollection<string>)entry.Value.ToList(),
            StringComparer.OrdinalIgnoreCase);
    }

    private static async Task<List<TopicPartition>> ResolveTopicPartitionsAsync(
        IKafkaAdminClient adminClient,
        IReadOnlyCollection<string> topics,
        TimeSpan requestTimeout,
        CancellationToken ct)
    {
        var collection = TopicCollection.OfTopicNames(topics);
        var result = await adminClient.DescribeTopicsAsync(
            collection,
            new DescribeTopicsOptions
            {
                RequestTimeout = requestTimeout
            },
            ct);

        var partitions = new List<TopicPartition>();

        foreach (var topic in result.TopicDescriptions)
        {
            if (topic.Error.IsError)
                continue;

            foreach (var partition in topic.Partitions)
                partitions.Add(new TopicPartition(topic.Name, new Partition(partition.Partition)));
        }

        return partitions;
    }

    private static async Task<List<TopicPartitionOffsetError>?> FetchGroupOffsetsAsync(
        IKafkaAdminClient adminClient,
        string groupId,
        List<TopicPartition> topicPartitions,
        TimeSpan requestTimeout,
        CancellationToken ct)
    {
        var result = await adminClient.ListConsumerGroupOffsetsAsync(
            [new ConsumerGroupTopicPartitions(groupId, topicPartitions)],
            new ListConsumerGroupOffsetsOptions
            {
                RequestTimeout = requestTimeout
            },
            ct);

        var groupResult = result.FirstOrDefault();
        return groupResult?.Partitions;
    }

    private static async Task<Dictionary<TopicPartition, long>> FetchEndOffsetsAsync(
        IKafkaAdminClient adminClient,
        List<TopicPartition> topicPartitions,
        TimeSpan requestTimeout,
        CancellationToken ct)
    {
        var offsetSpecs = topicPartitions
            .Select(partition => new TopicPartitionOffsetSpec
            {
                TopicPartition = partition,
                OffsetSpec = OffsetSpec.Latest()
            })
            .ToList();

        var result = await adminClient.ListOffsetsAsync(
            offsetSpecs,
            new ListOffsetsOptions
            {
                RequestTimeout = requestTimeout
            },
            ct);

        return result.ResultInfos
            .Where(info => !info.TopicPartitionOffsetError.Error.IsError)
            .ToDictionary(
                info => info.TopicPartitionOffsetError.TopicPartition,
                info => Math.Max(0, info.TopicPartitionOffsetError.Offset.Value));
    }
}
