using Confluent.Kafka.Admin;

namespace Infrastructure.Messaging.Kafka;

/// <summary>
/// Factory for creating Kafka admin clients from configured settings.
/// </summary>
public interface IKafkaAdminClientFactory
{
    /// <summary>
    /// Creates a configured admin client wrapper for the supplied settings.
    /// </summary>
    /// <param name="settings">The Kafka settings to apply.</param>
    IKafkaAdminClient Create(KafkaSettings settings);

    /// <summary>Creates an admin client with cancellation during credential resolution.</summary>
    Task<IKafkaAdminClient> CreateAsync(KafkaSettings settings, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return Task.FromResult(Create(settings));
    }
}

/// <summary>
/// Creates Kafka admin clients using the configured client factory.
/// Explicit partition offset inspection uses a non-joining, non-committing consumer
/// with the same secured connection configuration to avoid native admin coordinator failures.
/// </summary>
public sealed class KafkaAdminClientFactory(KafkaClientConfigFactory configFactory) : IKafkaAdminClientFactory
{
    public IKafkaAdminClient Create(KafkaSettings settings)
        => CreateAsync(settings, CancellationToken.None).GetAwaiter().GetResult();

    public async Task<IKafkaAdminClient> CreateAsync(KafkaSettings settings, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(settings);

        var config = await configFactory.CreateAdminClientConfigAsync(settings, cancellationToken).ConfigureAwait(false);
        var client = new AdminClientBuilder(config)
            .Build();

        return new KafkaAdminClient(client, config);
    }
}

/// <summary>
/// Wraps administrative operations used for topology inspection and validation.
/// </summary>
public interface IKafkaAdminClient : IDisposable
{
    /// <summary>
    /// Describes the specified Kafka topics.
    /// </summary>
    /// <param name="topics">The topics to describe.</param>
    /// <param name="options">Options controlling the request behavior.</param>
    /// <param name="ct">Cancellation token used to abort the request.</param>
    /// <returns>A task that completes with the topic descriptions.</returns>
    Task<DescribeTopicsResult> DescribeTopicsAsync(
        TopicCollection topics,
        DescribeTopicsOptions options,
        CancellationToken ct);

    /// <summary>
    /// Lists consumer group offsets for the supplied group partitions.
    /// </summary>
    /// <param name="groupPartitions">The consumer group partitions to query.</param>
    /// <param name="options">Options controlling the request behavior.</param>
    /// <param name="ct">Cancellation token used to abort the request.</param>
    /// <returns>A task that completes with the group offsets.</returns>
    Task<List<ListConsumerGroupOffsetsResult>> ListConsumerGroupOffsetsAsync(
        IEnumerable<ConsumerGroupTopicPartitions> groupPartitions,
        ListConsumerGroupOffsetsOptions options,
        CancellationToken ct);

    /// <summary>
    /// Lists offset metadata for the supplied topic partitions.
    /// </summary>
    /// <param name="topicPartitionOffsets">The topic partitions to query.</param>
    /// <param name="options">Options controlling the request behavior.</param>
    /// <param name="ct">Cancellation token used to abort the request.</param>
    /// <returns>A task that completes with the offset metadata.</returns>
    Task<ListOffsetsResult> ListOffsetsAsync(
        IEnumerable<TopicPartitionOffsetSpec> topicPartitionOffsets,
        ListOffsetsOptions options,
        CancellationToken ct);
}

/// <summary>
/// Default admin client wrapper that delegates to the Confluent Kafka client.
/// Factory-created instances safely inspect explicit partitions through a read-only consumer.
/// The raw-client constructor and all-partitions requests retain SDK behavior and remain
/// affected by librdkafka #5611 until its upstream fix is released.
/// </summary>
public sealed class KafkaAdminClient(IAdminClient adminClient) : IKafkaAdminClient
{
    private readonly KafkaCommittedOffsetsReader? committedOffsetsReader;

    internal KafkaAdminClient(IAdminClient adminClient, ClientConfig configuration) : this(adminClient)
    {
        committedOffsetsReader = new KafkaCommittedOffsetsReader(configuration,
            static config => new ConsumerBuilder<Ignore, Ignore>(config).Build());
    }

    public Task<DescribeTopicsResult> DescribeTopicsAsync(
        TopicCollection topics,
        DescribeTopicsOptions options,
        CancellationToken ct)
    {
        return adminClient.DescribeTopicsAsync(topics, options).WaitAsync(ct);
    }

    public Task<List<ListConsumerGroupOffsetsResult>> ListConsumerGroupOffsetsAsync(
        IEnumerable<ConsumerGroupTopicPartitions> groupPartitions,
        ListConsumerGroupOffsetsOptions options,
        CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(groupPartitions);
        ArgumentNullException.ThrowIfNull(options);
        ct.ThrowIfCancellationRequested();
        ConsumerGroupTopicPartitions[] groups = [.. groupPartitions];
        if (committedOffsetsReader is { } reader && groups is [var group]
            && group.TopicPartitions is { } selected)
        {
            TopicPartition[] partitions = [.. selected];
            if (partitions is not [])
                return reader.ReadAsync(group.Group, partitions, options, ct);
        }

        // Preserve the shipped raw-client/all-partitions contract. Runtime monitoring uses
        // the factory and explicit partitions; the upstream native fix is not released yet.
        return adminClient.ListConsumerGroupOffsetsAsync(groups, options).WaitAsync(ct);
    }

    public Task<ListOffsetsResult> ListOffsetsAsync(
        IEnumerable<TopicPartitionOffsetSpec> topicPartitionOffsets,
        ListOffsetsOptions options,
        CancellationToken ct)
    {
        return adminClient.ListOffsetsAsync(topicPartitionOffsets, options).WaitAsync(ct);
    }

    public void Dispose()
    {
        adminClient.Dispose();
    }
}
