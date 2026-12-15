namespace Infrastructure.Messaging.Kafka.Configuration.Settings;

/// <summary>
/// Default consumer configuration values applied when overrides are not provided.
/// </summary>
public sealed class ConsumerDefaults
{
    public int MaxProcessingAttempts { get; set; } = 5;

    public bool EnableAutoCommit { get; set; }

    public bool EnableAutoOffsetStore { get; set; }

    public GroupProtocol GroupProtocol { get; set; } = GroupProtocol.Classic;

    public string? GroupRemoteAssignor { get; set; }

    public PartitionAssignmentStrategy? PartitionAssignmentStrategy { get; set; }

    public int? SessionTimeoutMs { get; set; }

    public int? HeartbeatIntervalMs { get; set; }

    public int? MaxPollIntervalMs { get; set; }

    public int? MaxPartitionFetchBytes { get; set; }

    public int? FetchMaxBytes { get; set; }

    public int? QueuedMinMessages { get; set; }

    public int? QueuedMaxMessagesKbytes { get; set; }

    public int? FetchQueueBackoffMs { get; set; }

    public IsolationLevel IsolationLevel { get; set; } = IsolationLevel.ReadUncommitted;

    public int CommitBatchSize { get; set; } = 50;

    public int CommitIntervalMs { get; set; } = 1000;

    public bool ParallelHandlersEnabled { get; set; }

    public int MaxDegreeOfParallelism { get; set; } = 1;
}
