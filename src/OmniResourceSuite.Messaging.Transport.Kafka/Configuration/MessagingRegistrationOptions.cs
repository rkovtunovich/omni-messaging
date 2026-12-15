namespace Infrastructure.Messaging.Kafka.Configuration;

/// <summary>
/// Configuration choices evaluated when messaging services are registered.
/// </summary>
public sealed class MessagingRegistrationOptions
{
    /// <summary>
    /// Selects subscriptions to Kafka, messaging runtime, and outbox activity sources.
    /// Defaults to enabled. Metrics, host instrumentation, and subscriptions registered elsewhere are unaffected.
    /// </summary>
    public MessagingTracingMode Tracing { get; set; } = MessagingTracingMode.Enabled;

    internal MessagingTracingMode GetValidatedTracingMode()
    {
        var tracingMode = Tracing;
        if (tracingMode is not (MessagingTracingMode.Enabled or MessagingTracingMode.Disabled))
            throw new ArgumentOutOfRangeException(nameof(Tracing), tracingMode, "Select a supported messaging tracing mode.");
        return tracingMode;
    }
}
