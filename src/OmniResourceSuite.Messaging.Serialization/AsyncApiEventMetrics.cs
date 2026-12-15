using System.Collections.Concurrent;
using System.Diagnostics.Metrics;

namespace Infrastructure.Messaging.Serialization;

internal static class AsyncApiEventMetrics
{
    internal const string MeterName = AsyncApiEventTelemetry.MeterName;
    internal const string MeterVersion = AsyncApiEventTelemetry.MeterVersion;

    private static readonly Meter SharedMeter = new(MeterName, MeterVersion);
    private static readonly AsyncApiEventMetricSet SharedMetricSet = CreateMetricSet(SharedMeter);
    private static readonly ConcurrentDictionary<Meter, AsyncApiEventMetricSet> MetricSets = new();

    internal static AsyncApiEventMetricSet Default => SharedMetricSet;

    internal static AsyncApiEventMetricSet For(Meter? meter)
    {
        if (meter is null)
            return SharedMetricSet;

        return MetricSets.GetOrAdd(meter, CreateMetricSet);
    }

    internal static string NormalizeLabel(string? value) => string.IsNullOrWhiteSpace(value)
        ? "unknown"
        : value.Trim().ToLowerInvariant();

    private static AsyncApiEventMetricSet CreateMetricSet(Meter meter)
    {
        var decodeCounter = meter.CreateCounter<long>(
            "asyncapi_events_decode_total",
            unit: "events",
            description: "Count of AsyncAPI event decode attempts grouped by outcome.");

        var unknownSchemaCounter = meter.CreateCounter<long>(
            "asyncapi_events_unknown_schema_total",
            unit: "events",
            description: "Count of AsyncAPI events that referenced an unknown schema.");

        var validationFailedCounter = meter.CreateCounter<long>(
            "asyncapi_events_validation_failed_total",
            unit: "events",
            description: "Count of AsyncAPI events that failed validation after decoding.");

        return new AsyncApiEventMetricSet(decodeCounter, unknownSchemaCounter, validationFailedCounter);
    }
}

/// <summary>
/// Holds counters for AsyncAPI event decoding and validation telemetry.
/// </summary>
public sealed record AsyncApiEventMetricSet(
    Counter<long> DecodeCounter,
    Counter<long> UnknownSchemaCounter,
    Counter<long> ValidationFailedCounter);

internal static class AsyncApiDecodeStatus
{
    internal const string Success = "success";
    internal const string UnknownSchema = "unknown_schema";
    internal const string DecodeFailed = "decode_failed";
    internal const string ValidationFailed = "validation_failed";
}
