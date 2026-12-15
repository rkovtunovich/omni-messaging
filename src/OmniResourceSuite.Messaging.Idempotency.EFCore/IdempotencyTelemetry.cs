using System.Diagnostics.Metrics;

namespace Infrastructure.Messaging.Idempotency;

internal static class IdempotencyTelemetry
{
    internal const string MeterName = "Infrastructure.Messaging.Idempotency";

    private static readonly Meter Meter = new(MeterName);

    internal static readonly Counter<long> CleanupDeleted = Meter.CreateCounter<long>(
        "consumer_idempotency_cleanup_deleted",
        unit: "{record}",
        description: "Number of expired consumer idempotency records deleted.");

    internal static readonly Counter<long> CleanupFailures = Meter.CreateCounter<long>(
        "consumer_idempotency_cleanup_failures",
        unit: "{cycle}",
        description: "Number of consumer idempotency cleanup cycles that failed.");
}
