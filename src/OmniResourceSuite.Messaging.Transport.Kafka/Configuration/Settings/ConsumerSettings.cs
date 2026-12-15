namespace Infrastructure.Messaging.Kafka.Configuration.Settings;

using Infrastructure.Messaging.Abstraction;
using Infrastructure.Messaging.Idempotency.Abstractions;
using Infrastructure.Messaging.Kafka;
using Microsoft.Extensions.Configuration;

/// <summary>
/// Per-consumer configuration settings and helper resolution methods.
/// </summary>
public class ConsumerSettings
{
    public string Name { get; set; } = null!;

    public List<string>? SchemaIds { get; set; }

    public string GroupId { get; set; } = null!;

    [ConfigurationKeyName("MaxRetryAttempts")]
    public int? MaxProcessingAttempts { get; set; }

    [Obsolete("Use MaxProcessingAttempts instead.")]
    public int? MaxRetryAttempts
    {
        get => MaxProcessingAttempts;
        set => MaxProcessingAttempts = value;
    }

    public string? DeadLetterTopicName { get; set; }

    public ConsumerIdempotencySettings? Idempotency { get; set; }

    public bool? EnableAutoCommit { get; set; }

    public bool? EnableAutoOffsetStore { get; set; }

    public GroupProtocol? GroupProtocol { get; set; }

    public string? GroupInstanceId { get; set; }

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

    public IsolationLevel? IsolationLevel { get; set; }

    public int? MaxPollRecords { get; set; }

    public int? CommitBatchSize { get; set; }

    [ConfigurationKeyName("CommitIntervalMs")]
    public int? CommitIntervalMs { get; set; }

    public ConsumerDispatchSettings? Dispatch { get; set; }

    public IdempotencyOptions ResolveIdempotencyOptions(IdempotencyOptions defaults)
    {
        ArgumentNullException.ThrowIfNull(defaults);

        var overrides = Idempotency;
        if (overrides is null)
            return defaults;

        return defaults with
        {
            Enabled = overrides.Enabled ?? defaults.Enabled,
            ScopeMode = overrides.ScopeMode ?? defaults.ScopeMode,
            InProgressResetAfter = overrides.InProgressResetAfter ?? defaults.InProgressResetAfter,
            Retention = overrides.Retention ?? defaults.Retention,
            CleanupEnabled = overrides.CleanupEnabled ?? defaults.CleanupEnabled
        };
    }

    public ConsumerCommitOptions ResolveCommitOptions(ConsumerDefaults defaults)
    {
        ArgumentNullException.ThrowIfNull(defaults);

        var enableAutoCommit = EnableAutoCommit ?? defaults.EnableAutoCommit;
        var batchSize = CommitBatchSize ?? defaults.CommitBatchSize;
        var intervalMs = CommitIntervalMs ?? defaults.CommitIntervalMs;

        if (batchSize < 1)
            batchSize = 1;

        if (intervalMs < 0)
            intervalMs = 0;

        return new ConsumerCommitOptions(enableAutoCommit, batchSize, TimeSpan.FromMilliseconds(intervalMs));
    }

    public ConsumerClientOptions ResolveClientOptions(ConsumerDefaults defaults)
    {
        ArgumentNullException.ThrowIfNull(defaults);

        return new ConsumerClientOptions(
            EnableAutoCommit ?? defaults.EnableAutoCommit,
            EnableAutoOffsetStore ?? defaults.EnableAutoOffsetStore,
            GroupProtocol ?? defaults.GroupProtocol,
            NormalizeOptionalString(GroupInstanceId),
            NormalizeOptionalString(GroupRemoteAssignor) ?? NormalizeOptionalString(defaults.GroupRemoteAssignor),
            PartitionAssignmentStrategy ?? defaults.PartitionAssignmentStrategy,
            SessionTimeoutMs ?? defaults.SessionTimeoutMs,
            HeartbeatIntervalMs ?? defaults.HeartbeatIntervalMs,
            MaxPollIntervalMs ?? defaults.MaxPollIntervalMs,
            MaxPartitionFetchBytes ?? defaults.MaxPartitionFetchBytes,
            FetchMaxBytes ?? defaults.FetchMaxBytes,
            QueuedMinMessages ?? defaults.QueuedMinMessages,
            QueuedMaxMessagesKbytes ?? defaults.QueuedMaxMessagesKbytes,
            FetchQueueBackoffMs ?? defaults.FetchQueueBackoffMs,
            IsolationLevel ?? defaults.IsolationLevel);
    }

    public ConsumerDispatchProfile ResolveDispatchProfile(ConsumerDefaults defaults)
    {
        ArgumentNullException.ThrowIfNull(defaults);

        var defaultOptions = ResolveDispatchOptions(defaults, Dispatch);
        var overrides = new Dictionary<string, EventDispatchOptions>(StringComparer.OrdinalIgnoreCase);

        if (Dispatch?.EventOverrides is not null)
        {
            foreach (var (schemaId, overrideSettings) in Dispatch.EventOverrides)
            {
                if (string.IsNullOrWhiteSpace(schemaId))
                    continue;

                overrides[schemaId] = ResolveDispatchOptions(defaultOptions, overrideSettings);
            }
        }

        return new ConsumerDispatchProfile(defaultOptions, overrides);
    }

    private static EventDispatchOptions ResolveDispatchOptions(ConsumerDefaults defaults, ConsumerDispatchSettings? settings)
        => ResolveDispatchOptions(defaults, settings?.ParallelHandlersEnabled, settings?.MaxDegreeOfParallelism);

    private static EventDispatchOptions ResolveDispatchOptions(EventDispatchOptions defaults, EventDispatchOverride? settings)
        => ResolveDispatchOptions(defaults, settings?.ParallelHandlersEnabled, settings?.MaxDegreeOfParallelism);

    private static EventDispatchOptions ResolveDispatchOptions(ConsumerDefaults defaults, bool? parallelHandlersEnabled, int? maxDegreeOfParallelism)
    {
        var parallel = parallelHandlersEnabled ?? defaults.ParallelHandlersEnabled;
        var maxDegree = maxDegreeOfParallelism ?? defaults.MaxDegreeOfParallelism;

        if (maxDegree < 1)
            maxDegree = 1;

        if (!parallel)
            maxDegree = 1;

        return new EventDispatchOptions(parallel, maxDegree);
    }

    private static EventDispatchOptions ResolveDispatchOptions(EventDispatchOptions defaults, bool? parallelHandlersEnabled, int? maxDegreeOfParallelism)
    {
        var parallel = parallelHandlersEnabled ?? defaults.ParallelHandlersEnabled;
        var maxDegree = maxDegreeOfParallelism ?? defaults.MaxDegreeOfParallelism;

        if (maxDegree < 1)
            maxDegree = 1;

        if (!parallel)
            maxDegree = 1;

        return new EventDispatchOptions(parallel, maxDegree);
    }

    private static string? NormalizeOptionalString(string? value)
    {
        return string.IsNullOrWhiteSpace(value) ? null : value.Trim();
    }
}
