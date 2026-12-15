namespace Infrastructure.Messaging.Kafka;

/// <summary>
/// Represents lag metrics for a consumer group and topic.
/// </summary>
/// <param name="GroupId">The consumer group identifier.</param>
/// <param name="Topic">The topic name.</param>
/// <param name="Lag">The lag value.</param>
public sealed record KafkaConsumerLagEntry(string GroupId, string Topic, long Lag);

/// <summary>
/// Represents backlog metrics for a consumer group.
/// </summary>
/// <param name="GroupId">The consumer group identifier.</param>
/// <param name="Backlog">The total backlog across topics.</param>
public sealed record KafkaConsumerBacklogEntry(string GroupId, long Backlog);

/// <summary>
/// Captures a point-in-time snapshot of consumer lag and backlog metrics.
/// </summary>
/// <param name="LagByTopic">Lag values grouped by topic.</param>
/// <param name="BacklogByGroup">Backlog values grouped by consumer group.</param>
/// <param name="CapturedAt">The capture timestamp.</param>
public sealed record KafkaConsumerLagSnapshot(
    IReadOnlyCollection<KafkaConsumerLagEntry> LagByTopic,
    IReadOnlyCollection<KafkaConsumerBacklogEntry> BacklogByGroup,
    DateTimeOffset CapturedAt);

/// <summary>
/// Stores the latest Kafka consumer lag snapshot for monitoring.
/// </summary>
public sealed class KafkaConsumerLagStore
{
    private readonly object _sync = new();
    private KafkaConsumerLagSnapshot _snapshot = new([], [], DateTimeOffset.MinValue);

    public KafkaConsumerLagSnapshot GetSnapshot()
    {
        lock (_sync)
        {
            return _snapshot;
        }
    }

    public void Update(KafkaConsumerLagSnapshot snapshot)
    {
        ArgumentNullException.ThrowIfNull(snapshot);

        lock (_sync)
        {
            _snapshot = snapshot;
        }
    }
}
