namespace Infrastructure.Messaging.Abstraction;

/// <summary>
/// Defines the shared meter and activity source names used by the messaging stack.
/// </summary>
public static class MessagingTelemetry
{
    /// <summary>
    /// Transport-neutral inbound processing telemetry names.
    /// </summary>
    public static class Runtime
    {
        public const string ActivitySourceName = "Infrastructure.Messaging.Runtime";
        public const string MeterName = "Infrastructure.Messaging.Runtime";
    }

    /// <summary>
    /// Transactional outbox telemetry names.
    /// </summary>
    public static class Outbox
    {
        public const string ActivitySourceName = "Infrastructure.Messaging.Outbox";
        public const string MeterName = "Infrastructure.Messaging.Outbox";
    }
}
