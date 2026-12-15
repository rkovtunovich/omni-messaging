using System.Diagnostics;
using System.Diagnostics.Metrics;
using Infrastructure.Messaging.Runtime.Envelopes;

namespace Infrastructure.Messaging.Runtime.Processing;

internal static class InboundMessagingTelemetry
{
    private static readonly ActivitySource ActivitySource = new(MessagingTelemetry.Runtime.ActivitySourceName);
    private static readonly Meter Meter = new(MessagingTelemetry.Runtime.MeterName);

    private static readonly Counter<long> Outcomes = Meter.CreateCounter<long>(
        "messaging_inbound_outcomes_total",
        unit: "deliveries",
        description: "Transport-neutral inbound outcomes grouped by logical messaging metadata.");

    private static readonly Histogram<double> ProcessingDuration = Meter.CreateHistogram<double>(
        "messaging_inbound_processing_duration_ms",
        unit: "ms",
        description: "Transport-neutral inbound processing duration grouped by logical messaging metadata.");

    internal static Activity? StartActivity(
        InboundTransportMessage message,
        EventEnvelopeHeaderNames headerNames)
    {
        var parent = TryParseParent(message.Headers.GetValueOrDefault(headerNames.TraceParent));
        var activity = ActivitySource.StartActivity(
            "messaging.process",
            ActivityKind.Consumer,
            parent != default ? parent : default);
        if (activity is null)
            return null;

        activity.SetTag("messaging.system", Normalize(message.DeliveryIdentity.TransportName));
        activity.SetTag("messaging.operation", "process");
        activity.SetTag("messaging.consumer_id", Normalize(message.SubscriptionKey));
        activity.SetTag("omni.messaging.logical_route", Normalize(message.LogicalRoute));
        activity.SetTag("messaging.message.schema_id", Normalize(message.Headers.GetValueOrDefault(headerNames.SchemaId)));
        activity.SetTag("messaging.message.schema_version", ParseVersion(message.Headers.GetValueOrDefault(headerNames.SchemaVersion)));
        activity.SetTag("messaging.message.content_type", Normalize(message.Headers.GetValueOrDefault(headerNames.ContentType)));

        return activity;
    }

    internal static void CompleteActivity(
        Activity? activity,
        InboundTransportMessage message,
        EventEnvelopeHeaderNames headerNames,
        MessageDispositionResult result,
        long startedAtTimestamp)
    {
        Record(message, headerNames, result.Outcome, startedAtTimestamp);

        if (activity is null)
            return;

        activity.SetTag("messaging.outcome", Normalize(result.Outcome));
        activity.SetTag("omni.messaging.disposition", result.Disposition.ToString().ToLowerInvariant());
        if (result.Exception is not null)
            activity.SetStatus(ActivityStatusCode.Error, result.Exception.Message);
    }

    internal static void CancelActivity(
        Activity? activity,
        InboundTransportMessage message,
        EventEnvelopeHeaderNames headerNames,
        long startedAtTimestamp)
    {
        Record(message, headerNames, "cancelled", startedAtTimestamp);
        activity?.SetTag("messaging.outcome", "cancelled");
        activity?.SetStatus(ActivityStatusCode.Error, "Inbound processing was cancelled.");
    }

    internal static void FailActivity(
        Activity? activity,
        InboundTransportMessage message,
        EventEnvelopeHeaderNames headerNames,
        Exception exception,
        long startedAtTimestamp)
    {
        Record(message, headerNames, "failed", startedAtTimestamp);
        activity?.SetTag("messaging.outcome", "failed");
        activity?.SetStatus(ActivityStatusCode.Error, exception.Message);
    }

    private static void Record(
        InboundTransportMessage message,
        EventEnvelopeHeaderNames headerNames,
        string outcome,
        long startedAtTimestamp)
    {
        var tags = CreateMetricTags(message, headerNames, outcome);
        Outcomes.Add(1, tags);
        ProcessingDuration.Record(Stopwatch.GetElapsedTime(startedAtTimestamp).TotalMilliseconds, tags);
    }

    private static KeyValuePair<string, object?>[] CreateMetricTags(
        InboundTransportMessage message,
        EventEnvelopeHeaderNames headerNames,
        string outcome)
    {
        return
        [
            KeyValuePair.Create<string, object?>("logicalRoute", Normalize(message.LogicalRoute)),
            KeyValuePair.Create<string, object?>("subscription", Normalize(message.SubscriptionKey)),
            KeyValuePair.Create<string, object?>("transport", Normalize(message.DeliveryIdentity.TransportName)),
            KeyValuePair.Create<string, object?>("contractId", Normalize(message.Headers.GetValueOrDefault(headerNames.SchemaId))),
            KeyValuePair.Create<string, object?>("contractVersion", ParseVersion(message.Headers.GetValueOrDefault(headerNames.SchemaVersion))),
            KeyValuePair.Create<string, object?>("outcome", Normalize(outcome))
        ];
    }

    private static ActivityContext TryParseParent(string? traceParent)
    {
        if (string.IsNullOrWhiteSpace(traceParent))
            return default;

        return ActivityContext.TryParse(traceParent, null, out var context)
            ? context
            : default;
    }

    private static int ParseVersion(string? value) => int.TryParse(
        value,
        System.Globalization.NumberStyles.None,
        System.Globalization.CultureInfo.InvariantCulture,
        out var version)
        ? version
        : -1;

    private static string Normalize(string? value) => string.IsNullOrWhiteSpace(value)
        ? "unknown"
        : value.Trim().ToLowerInvariant();
}
