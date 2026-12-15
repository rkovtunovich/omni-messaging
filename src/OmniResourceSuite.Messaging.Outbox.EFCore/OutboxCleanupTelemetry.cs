using System.Diagnostics.Metrics;

namespace Infrastructure.Messaging.Outbox;

internal static class OutboxCleanupTelemetry
{
    private static readonly Meter Meter = new(OutboxTelemetry.MeterName);
    private static readonly Counter<long> Cycles = Meter.CreateCounter<long>("messaging_outbox_cleanup_cycles_total");
    private static readonly Counter<long> Deleted = Meter.CreateCounter<long>("messaging_outbox_cleanup_deleted_total", "messages");

    internal static void Record(OutboxCleanupResult result)
    {
        Cycles.Add(1, new KeyValuePair<string, object?>("outcome", result.Outcome.ToString()));
        if (result.Deleted > 0)
            Deleted.Add(result.Deleted);
    }
}
