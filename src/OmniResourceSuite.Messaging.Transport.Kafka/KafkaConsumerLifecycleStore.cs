namespace Infrastructure.Messaging.Kafka;

/// <summary>
/// Current supervised lifecycle state for a Kafka consumer.
/// </summary>
public enum KafkaConsumerLifecycleState
{
    Running,
    Degraded,
    Restarting,
    Stopped
}

/// <summary>
/// Snapshot of a supervised Kafka consumer lifecycle state.
/// </summary>
public sealed record KafkaConsumerLifecycleSnapshot(
    string ConsumerName,
    KafkaConsumerLifecycleState State,
    string FailureCategory,
    int RestartAttempt,
    DateTimeOffset LastTransitionAtUtc);

/// <summary>
/// Stores bounded lifecycle state for supervised Kafka consumers.
/// </summary>
public sealed class KafkaConsumerLifecycleStore(TimeProvider timeProvider)
{
    private const string NoFailureCategory = "none";
    private readonly ConcurrentDictionary<string, KafkaConsumerLifecycleSnapshot> _snapshots =
        new(StringComparer.OrdinalIgnoreCase);
    private readonly TimeProvider _timeProvider = timeProvider;

    public void MarkRunning(string consumerName, int restartAttempt)
    {
        Update(consumerName, KafkaConsumerLifecycleState.Running, NoFailureCategory, restartAttempt);
    }

    public void MarkDegraded(string consumerName, string failureCategory, int restartAttempt)
    {
        Update(consumerName, KafkaConsumerLifecycleState.Degraded, failureCategory, restartAttempt);
    }

    public void MarkRestarting(string consumerName, string failureCategory, int restartAttempt)
    {
        Update(consumerName, KafkaConsumerLifecycleState.Restarting, failureCategory, restartAttempt);
    }

    public void MarkStopped(string consumerName, int restartAttempt)
    {
        Update(consumerName, KafkaConsumerLifecycleState.Stopped, NoFailureCategory, restartAttempt);
    }

    public IReadOnlyCollection<KafkaConsumerLifecycleSnapshot> GetSnapshots()
    {
        return _snapshots.Values
            .OrderBy(snapshot => snapshot.ConsumerName, StringComparer.OrdinalIgnoreCase)
            .ToArray();
    }

    private void Update(
        string consumerName,
        KafkaConsumerLifecycleState state,
        string? failureCategory,
        int restartAttempt)
    {
        var normalizedConsumerName = NormalizeConsumerName(consumerName);
        var effectiveFailureCategory = string.IsNullOrWhiteSpace(failureCategory)
            ? NoFailureCategory
            : failureCategory.Trim();
        var snapshot = new KafkaConsumerLifecycleSnapshot(
            normalizedConsumerName,
            state,
            effectiveFailureCategory,
            Math.Max(0, restartAttempt),
            _timeProvider.GetUtcNow());

        _snapshots.AddOrUpdate(normalizedConsumerName, snapshot, (_, _) => snapshot);
        KafkaTelemetry.RecordConsumerLifecycleTransition(
            normalizedConsumerName,
            state,
            effectiveFailureCategory);
    }

    private static string NormalizeConsumerName(string consumerName)
    {
        if (string.IsNullOrWhiteSpace(consumerName))
            return "unknown";

        return consumerName.Trim();
    }
}
