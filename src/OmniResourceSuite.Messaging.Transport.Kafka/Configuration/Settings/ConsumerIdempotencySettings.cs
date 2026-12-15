namespace Infrastructure.Messaging.Kafka.Configuration.Settings;

using Infrastructure.Messaging.Idempotency.Abstractions;

/// <summary>
/// Per-consumer overrides for idempotency behavior.
/// </summary>
public sealed class ConsumerIdempotencySettings
{
    public bool? Enabled { get; set; }

    public IdempotencyScopeMode? ScopeMode { get; set; }

    public TimeSpan? InProgressResetAfter { get; set; }

    public TimeSpan? Retention { get; set; }

    public bool? CleanupEnabled { get; set; }
}
