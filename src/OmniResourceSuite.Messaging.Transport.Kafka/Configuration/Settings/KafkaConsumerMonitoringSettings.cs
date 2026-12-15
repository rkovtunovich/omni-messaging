namespace Infrastructure.Messaging.Kafka.Configuration.Settings;

/// <summary>
/// Configuration for Kafka consumer lag monitoring and thresholds.
/// </summary>
public sealed class KafkaConsumerMonitoringSettings
{
    public bool Enabled { get; set; } = true;

    public TimeSpan PollInterval { get; set; } = TimeSpan.FromSeconds(30);

    public TimeSpan RequestTimeout { get; set; } = TimeSpan.FromSeconds(10);

    public long LagThreshold { get; set; } = 10_000;

    public long BacklogThreshold { get; set; } = 50_000;

    public Dictionary<string, long> GroupLagThresholds { get; set; } = new(StringComparer.OrdinalIgnoreCase);

    public Dictionary<string, long> GroupBacklogThresholds { get; set; } = new(StringComparer.OrdinalIgnoreCase);

    /// <summary>
    /// Resolves the lag threshold for the specified consumer group.
    /// </summary>
    /// <param name="groupId">The consumer group identifier.</param>
    /// <returns>The lag threshold value.</returns>
    public long ResolveLagThreshold(string groupId)
    {
        if (GroupLagThresholds.TryGetValue(groupId, out var threshold))
            return threshold;

        return LagThreshold;
    }

    /// <summary>
    /// Resolves the backlog threshold for the specified consumer group.
    /// </summary>
    /// <param name="groupId">The consumer group identifier.</param>
    /// <returns>The backlog threshold value.</returns>
    public long ResolveBacklogThreshold(string groupId)
    {
        if (GroupBacklogThresholds.TryGetValue(groupId, out var threshold))
            return threshold;

        return BacklogThreshold;
    }
}
