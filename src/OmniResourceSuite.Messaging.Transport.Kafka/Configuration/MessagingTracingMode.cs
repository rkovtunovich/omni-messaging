namespace Infrastructure.Messaging.Kafka.Configuration;

/// <summary>
/// Controls registration of Kafka, messaging runtime, and outbox activity sources.
/// </summary>
public enum MessagingTracingMode
{
    /// <summary>
    /// Subscribes to all three messaging activity sources.
    /// </summary>
    Enabled = 0,

    /// <summary>
    /// Omits messaging activity-source subscriptions while retaining messaging metrics.
    /// </summary>
    Disabled = 1
}
