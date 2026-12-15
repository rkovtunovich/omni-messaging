namespace Infrastructure.Messaging.Kafka.Configuration.Settings;

/// <summary>
/// Resolved Kafka consumer client options after applying defaults and per-consumer overrides.
/// </summary>
public sealed record ConsumerClientOptions(
    bool EnableAutoCommit,
    bool EnableAutoOffsetStore,
    GroupProtocol GroupProtocol,
    string? GroupInstanceId,
    string? GroupRemoteAssignor,
    PartitionAssignmentStrategy? PartitionAssignmentStrategy,
    int? SessionTimeoutMs,
    int? HeartbeatIntervalMs,
    int? MaxPollIntervalMs,
    int? MaxPartitionFetchBytes,
    int? FetchMaxBytes,
    int? QueuedMinMessages,
    int? QueuedMaxMessagesKbytes,
    int? FetchQueueBackoffMs,
    IsolationLevel IsolationLevel);
