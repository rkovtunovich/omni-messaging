using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using Infrastructure.Messaging.Abstraction;
using Infrastructure.Messaging.Runtime.Envelopes;

namespace Infrastructure.Messaging.Outbox;

internal enum OutboxTransition
{
    Enqueue,
    Reserve,
    Dispatched,
    Retry,
    Failed,
    Released,
    Rollback
}

internal static class OutboxTelemetry
{
    internal const string ActivitySourceName = MessagingTelemetry.Outbox.ActivitySourceName;
    internal const string MeterName = MessagingTelemetry.Outbox.MeterName;

    private static readonly ActivitySource ActivitySource = new(ActivitySourceName);
    private static readonly Meter Meter = new(MeterName);

    private static readonly Counter<long> Transitions = Meter.CreateCounter<long>(
        "messaging_outbox_transitions_total",
        unit: "events",
        description: "Outbox lifecycle transitions grouped by bounded message metadata and transition type.");

    private static readonly Histogram<long> PendingMessages = Meter.CreateHistogram<long>(
        "messaging_outbox_pending_messages",
        unit: "messages",
        description: "Pending outbox rows sampled at the start of dispatcher cycles.");

    private static readonly ObservableGauge<long> DuePendingMessages = Meter.CreateObservableGauge<long>(
        "messaging_outbox_due_pending_messages",
        ObserveDuePendingMessages,
        unit: "messages",
        description: "Due pending outbox rows grouped by bounded message metadata.");

    private static readonly ObservableGauge<long> OldestDueMessageAge = Meter.CreateObservableGauge<long>(
        "messaging_outbox_oldest_due_message_age_ms",
        ObserveOldestDueMessageAge,
        unit: "ms",
        description: "Oldest due pending outbox row age grouped by bounded message metadata.");

    private static readonly Histogram<double> MessageAge = Meter.CreateHistogram<double>(
        "messaging_outbox_message_age_ms",
        unit: "ms",
        description: "Age of outbox rows when lifecycle transitions are recorded.");

    private static readonly Histogram<double> DispatchDuration = Meter.CreateHistogram<double>(
        "messaging_outbox_dispatch_duration_ms",
        unit: "ms",
        description: "Time spent executing a single outbox dispatch attempt.");

    private static readonly Counter<long> StaleReleases = Meter.CreateCounter<long>(
        "messaging_outbox_stale_releases_total",
        unit: "messages",
        description: "Count of stale in-progress outbox rows released back to pending.");

    private static readonly ConcurrentDictionary<OutboxDuePendingMetricKey, OutboxDuePendingMetricValue> DuePendingSnapshots = new();

    internal static Activity? StartEnqueueActivity(
        OutboxMessage message,
        OutboundTransportMessage outboundEvent,
        EventEnvelopeHeaderNames headerNames)
    {
        var activity = ActivitySource.StartActivity("messaging.outbox.enqueue", ActivityKind.Internal);
        EnrichActivity(activity, message, outboundEvent, headerNames, "enqueue");
        return activity;
    }

    internal static Activity? StartDispatchActivity(
        OutboxMessage message,
        OutboundTransportMessage outboundEvent,
        EventEnvelopeHeaderNames headerNames)
    {
        var activity = ActivitySource.StartActivity(
            "messaging.outbox.dispatch",
            ActivityKind.Internal,
            parentContext: default,
            tags: null,
            links: CreateLinks(outboundEvent.Headers, headerNames.TraceParent));

        EnrichActivity(activity, message, outboundEvent, headerNames, "dispatch");
        return activity;
    }

    internal static Activity? StartReleaseActivity(int releasedCount, TimeSpan resetAfter)
    {
        var activity = ActivitySource.StartActivity("messaging.outbox.release", ActivityKind.Internal);
        if (activity is null)
            return null;

        activity.SetTag("messaging.operation", "release");
        activity.SetTag("omni.messaging.outbox.released_count", releasedCount);
        activity.SetTag("omni.messaging.outbox.reset_after_ms", resetAfter.TotalMilliseconds);

        return activity;
    }

    internal static void CompleteActivity(Activity? activity, string outcome, Exception? exception = null)
    {
        if (activity is null)
            return;

        activity.SetTag("messaging.outcome", NormalizeLabel(outcome));

        if (exception is not null)
            activity.SetStatus(ActivityStatusCode.Error, exception.Message);
    }

    internal static void RecordPendingMessages(long pendingCount)
    {
        PendingMessages.Record(pendingCount);
    }

    internal static void RecordDuePendingMessages(IReadOnlyCollection<OutboxDuePendingSnapshot> snapshots)
    {
        ArgumentNullException.ThrowIfNull(snapshots);

        foreach (var key in DuePendingSnapshots.Keys)
            DuePendingSnapshots[key] = OutboxDuePendingMetricValue.Empty;

        foreach (var snapshot in snapshots)
        {
            var key = OutboxDuePendingMetricKey.FromSnapshot(snapshot);

            DuePendingSnapshots[key] = new OutboxDuePendingMetricValue(
                Math.Max(0, snapshot.Count),
                snapshot.OldestOccurredAtUtc);
        }
    }

    internal static void RecordDispatchDuration(
        OutboxMessage message,
        long startedAtTimestamp,
        string outcome)
    {
        DispatchDuration.Record(
            Stopwatch.GetElapsedTime(startedAtTimestamp).TotalMilliseconds,
            KeyValuePair.Create<string, object?>("logicalRoute", NormalizeLabel(message.LogicalRoute)),
            KeyValuePair.Create<string, object?>("transport", NormalizeLabel(message.TransportName)),
            KeyValuePair.Create<string, object?>("contractId", NormalizeLabel(message.ContractId)),
            KeyValuePair.Create<string, object?>("contractVersion", message.ContractVersion),
            KeyValuePair.Create<string, object?>("contentType", NormalizeLabel(message.ContentType)),
            KeyValuePair.Create<string, object?>("outcome", NormalizeLabel(outcome)));
    }

    internal static void RecordTransition(OutboxMessage message, OutboxTransition transition)
    {
        Transitions.Add(
            1,
            KeyValuePair.Create<string, object?>("logicalRoute", NormalizeLabel(message.LogicalRoute)),
            KeyValuePair.Create<string, object?>("transport", NormalizeLabel(message.TransportName)),
            KeyValuePair.Create<string, object?>("contractId", NormalizeLabel(message.ContractId)),
            KeyValuePair.Create<string, object?>("contractVersion", message.ContractVersion),
            KeyValuePair.Create<string, object?>("contentType", NormalizeLabel(message.ContentType)),
            KeyValuePair.Create<string, object?>("transition", MapTransition(transition)));

        MessageAge.Record(
            GetAgeMilliseconds(message),
            KeyValuePair.Create<string, object?>("logicalRoute", NormalizeLabel(message.LogicalRoute)),
            KeyValuePair.Create<string, object?>("transport", NormalizeLabel(message.TransportName)),
            KeyValuePair.Create<string, object?>("contractId", NormalizeLabel(message.ContractId)),
            KeyValuePair.Create<string, object?>("contractVersion", message.ContractVersion),
            KeyValuePair.Create<string, object?>("contentType", NormalizeLabel(message.ContentType)),
            KeyValuePair.Create<string, object?>("transition", MapTransition(transition)));
    }

    internal static void RecordTransitionCount(long count, OutboxTransition transition)
    {
        if (count <= 0)
            return;

        Transitions.Add(
            count,
            KeyValuePair.Create<string, object?>("transition", MapTransition(transition)));

        if (transition == OutboxTransition.Released)
            StaleReleases.Add(count);
    }

    private static IEnumerable<ActivityLink> CreateLinks(
        IReadOnlyDictionary<string, string?> headers,
        string traceParentHeaderName)
    {
        var traceParent = GetHeaderValue(headers, traceParentHeaderName);
        if (string.IsNullOrWhiteSpace(traceParent))
            return [];

        return ActivityContext.TryParse(traceParent, null, out var context)
            ? [new ActivityLink(context)]
            : [];
    }

    private static IEnumerable<Measurement<long>> ObserveDuePendingMessages()
    {
        foreach (var pair in DuePendingSnapshots)
            yield return new Measurement<long>(
                pair.Value.Count,
                CreateMetricTags(pair.Key));
    }

    private static IEnumerable<Measurement<long>> ObserveOldestDueMessageAge()
    {
        foreach (var pair in DuePendingSnapshots)
            yield return new Measurement<long>(
                GetOldestDueMessageAgeMilliseconds(pair.Value),
                CreateMetricTags(pair.Key));
    }

    private static long GetOldestDueMessageAgeMilliseconds(OutboxDuePendingMetricValue value)
    {
        if (value.Count <= 0)
            return 0;

        return Math.Max(0, (long)(DateTimeOffset.UtcNow - value.OldestOccurredAtUtc).TotalMilliseconds);
    }

    private static KeyValuePair<string, object?>[] CreateMetricTags(OutboxDuePendingMetricKey key)
    {
        return
        [
            KeyValuePair.Create<string, object?>("logicalRoute", key.LogicalRoute),
            KeyValuePair.Create<string, object?>("transport", key.TransportName),
            KeyValuePair.Create<string, object?>("contractId", key.ContractId),
            KeyValuePair.Create<string, object?>("contractVersion", key.ContractVersion),
            KeyValuePair.Create<string, object?>("contentType", key.ContentType)
        ];
    }

    private static void EnrichActivity(
        Activity? activity,
        OutboxMessage message,
        OutboundTransportMessage outboundEvent,
        EventEnvelopeHeaderNames headerNames,
        string operation)
    {
        if (activity is null)
            return;

        activity.SetTag("messaging.system", outboundEvent.Binding.TransportName);
        activity.SetTag("messaging.destination", outboundEvent.Binding.Destination);
        activity.SetTag("messaging.destination_kind", "channel");
        activity.SetTag("omni.messaging.logical_route", outboundEvent.Binding.LogicalRoute);
        activity.SetTag("omni.messaging.binding_version", outboundEvent.Binding.BindingVersion);
        activity.SetTag("messaging.operation", NormalizeLabel(operation));
        activity.SetTag("messaging.message.schema_id", NormalizeLabel(outboundEvent.ContractId));
        activity.SetTag("messaging.message.schema_version", outboundEvent.ContractVersion);
        activity.SetTag("messaging.message.content_type", NormalizeLabel(outboundEvent.ContentType));
        activity.SetTag("omni.messaging.outbox.id", message.OutboxId.ToString("D"));
        activity.SetTag("omni.messaging.outbox.state", MapState(message.State));
        activity.SetTag("omni.messaging.outbox.attempt", message.Attempts + 1);
        activity.SetTag("omni.messaging.outbox.age_ms", GetAgeMilliseconds(message));

        if (outboundEvent.EventId != Guid.Empty)
            activity.SetTag("messaging.message.id", outboundEvent.EventId.ToString("D"));

        var correlationId = GetHeaderValue(outboundEvent.Headers, headerNames.CorrelationId);
        if (!string.IsNullOrWhiteSpace(correlationId))
            activity.SetTag("messaging.message.conversation_id", correlationId);
    }

    private static double GetAgeMilliseconds(OutboxMessage message)
    {
        return Math.Max(0, (DateTimeOffset.UtcNow - message.OccurredAtUtc).TotalMilliseconds);
    }

    private static string MapState(OutboxMessageState state)
    {
        return state switch
        {
            OutboxMessageState.Pending => "pending",
            OutboxMessageState.InProgress => "in_progress",
            OutboxMessageState.Dispatched => "dispatched",
            OutboxMessageState.Failed => "failed",
            _ => "unknown"
        };
    }

    private static string MapTransition(OutboxTransition transition)
    {
        return transition switch
        {
            OutboxTransition.Enqueue => "enqueue",
            OutboxTransition.Reserve => "reserve",
            OutboxTransition.Dispatched => "dispatched",
            OutboxTransition.Retry => "retry",
            OutboxTransition.Failed => "failed",
            OutboxTransition.Released => "released",
            OutboxTransition.Rollback => "rollback",
            _ => "unknown"
        };
    }

    private static string NormalizeLabel(string? value) => string.IsNullOrWhiteSpace(value)
        ? "unknown"
        : value.Trim().ToLowerInvariant();

    private static string? GetHeaderValue(IReadOnlyDictionary<string, string?> headers, string name)
    {
        if (headers.TryGetValue(name, out var value))
            return value;

        foreach (var pair in headers)
            if (string.Equals(pair.Key, name, StringComparison.OrdinalIgnoreCase))
                return pair.Value;

        return null;
    }

    private readonly record struct OutboxDuePendingMetricKey(
        string LogicalRoute,
        string TransportName,
        string ContractId,
        int ContractVersion,
        string ContentType)
    {
        internal static OutboxDuePendingMetricKey FromSnapshot(OutboxDuePendingSnapshot snapshot)
        {
            return new OutboxDuePendingMetricKey(
                NormalizeLabel(snapshot.LogicalRoute),
                NormalizeLabel(snapshot.TransportName),
                NormalizeLabel(snapshot.ContractId),
                snapshot.ContractVersion,
                NormalizeLabel(snapshot.ContentType));
        }
    }

    private readonly record struct OutboxDuePendingMetricValue(long Count, DateTimeOffset OldestOccurredAtUtc)
    {
        internal static OutboxDuePendingMetricValue Empty { get; } = new(0, DateTimeOffset.MinValue);
    }
}
