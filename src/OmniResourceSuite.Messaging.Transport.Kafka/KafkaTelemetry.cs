using System.Diagnostics.Metrics;

namespace Infrastructure.Messaging.Kafka;

internal enum ConsumerProcessingOutcome
{
    Success,
    Skipped,
    Retry,
    DeadLettered,
    Halted
}

internal enum ProducerPublishStatus
{
    Persisted,
    NotPersisted,
    Exception
}

internal enum ProducerOrderingKeyMode
{
    Null,
    Resolved
}

internal enum ProducerPartitionKeySource
{
    Rule,
    Override
}

internal enum IdempotencyClaimResult
{
    Proceed,
    AlreadyProcessed,
    InProgressOther,
    Takeover,
    FailedSkip,
    NoKey
}

internal enum ConsumerRetryAttemptOutcome
{
    Recorded,
    Cleared,
    ClearFailed,
    StoreError
}

internal enum ConsumerClientOperation
{
    Consume,
    Commit
}

internal static class KafkaTelemetry
{
    internal const string ActivitySourceName = "Infrastructure.Messaging.Kafka";
    internal const string MeterName = KafkaMetrics.MeterName;

    private static readonly ActivitySource ActivitySource = new(ActivitySourceName);
    private static readonly Meter Meter = new(MeterName);

    private static readonly Histogram<double> ConsumerProcessingDuration = Meter.CreateHistogram<double>(
        KafkaMetrics.ConsumerProcessingDuration,
        unit: "ms",
        description: "Time taken to decode and handle Kafka events.");

    private static readonly Counter<long> ConsumerDeadLetters = Meter.CreateCounter<long>(
        KafkaMetrics.ConsumerDeadLetters,
        unit: "events",
        description: "Count of Kafka consumer dead-letter emissions grouped by topic and reason.");

    private static readonly Histogram<long> ConsumerLag = Meter.CreateHistogram<long>(
        KafkaMetrics.ConsumerLag,
        unit: "messages",
        description: "Kafka consumer lag at the time an event was processed.");

    private static readonly Counter<long> ProducerPublishes = Meter.CreateCounter<long>(
        KafkaMetrics.ProducerPublishes,
        unit: "events",
        description: "Kafka producer publish attempts grouped by outcome.");

    private static readonly Counter<long> ConsumerIdempotencyClaims = Meter.CreateCounter<long>(
        KafkaMetrics.ConsumerIdempotencyClaims,
        unit: "claims",
        description: "Kafka consumer idempotency claim attempts grouped by result.");

    private static readonly Counter<long> ConsumerIdempotencyStoreErrors = Meter.CreateCounter<long>(
        KafkaMetrics.ConsumerIdempotencyStoreErrors,
        unit: "errors",
        description: "Kafka consumer idempotency store errors grouped by consumer and topic.");

    private static readonly Counter<long> ConsumerRetryAttempts = Meter.CreateCounter<long>(
        KafkaMetrics.ConsumerRetryAttempts,
        unit: "attempts",
        description: "Kafka consumer retry-attempt store operations grouped by result.");

    private static readonly Counter<long> ConsumerClientRetries = Meter.CreateCounter<long>(
        KafkaMetrics.ConsumerClientRetries,
        unit: "retries",
        description: "Kafka consumer client retries grouped by consumer and bounded client operation.");

    private static readonly Counter<long> ConsumerLifecycleTransitions = Meter.CreateCounter<long>(
        KafkaMetrics.ConsumerLifecycleTransitions,
        unit: "transitions",
        description: "Kafka supervised consumer lifecycle transitions grouped by consumer, state, and failure category.");

    internal static Activity? StartConsumerActivity(
        string consumerName,
        string topic,
        int? partition,
        long? offset,
        IReadOnlyDictionary<string, string?> headers,
        string? schemaId,
        int? schemaVersion,
        string? contentType,
        string traceParentHeaderName)
    {
        var parent = TryParseParent(headers.GetValue(traceParentHeaderName));

        var activity = ActivitySource.StartActivity(
            "kafka.consume",
            ActivityKind.Consumer,
            parent != default ? parent : default);

        if (activity is null)
            return null;

        activity.SetTag("messaging.system", "kafka");
        activity.SetTag("messaging.destination", topic);
        activity.SetTag("messaging.operation", "process");
        activity.SetTag("messaging.kafka.partition", partition);
        activity.SetTag("messaging.kafka.message.offset", offset);
        activity.SetTag("messaging.consumer_id", consumerName);
        activity.SetTag("messaging.message.schema_id", NormalizeLabel(schemaId));
        activity.SetTag("messaging.message.schema_version", schemaVersion);
        activity.SetTag("messaging.message.content_type", NormalizeLabel(contentType));

        return activity;
    }

    internal static void EnrichConsumerActivity(Activity? activity, IEvent @event, string? contentType)
    {
        if (activity is null)
            return;

        activity.SetTag("messaging.message.id", @event.EventId);
        activity.SetTag("messaging.message.conversation_id", @event.CorrelationId);
        activity.SetTag("messaging.message.schema_id", NormalizeLabel(@event.SchemaId));
        activity.SetTag("messaging.message.schema_version", @event.Version);
        activity.SetTag("messaging.message.content_type", NormalizeLabel(contentType));
    }

    internal static Activity? StartProducerActivity(
        OutboundTransportMessage outboundEvent,
        ProducerOrderingKeyMode partitionKeyMode,
        ProducerPartitionKeySource? keySource)
    {
        var activity = ActivitySource.StartActivity("kafka.produce", ActivityKind.Producer);

        if (activity is null)
            return null;

        activity.SetTag("messaging.system", "kafka");
        activity.SetTag("messaging.destination", outboundEvent.Binding.Destination);
        activity.SetTag("messaging.destination_kind", "topic");
        activity.SetTag("messaging.operation", "publish");
        activity.SetTag("messaging.message.schema_id", NormalizeLabel(outboundEvent.ContractId));
        activity.SetTag("messaging.message.schema_version", outboundEvent.ContractVersion);
        activity.SetTag("messaging.message.content_type", NormalizeLabel(outboundEvent.ContentType));
        activity.SetTag("messaging.message.partition_key_mode", MapOrderingKeyMode(partitionKeyMode));

        activity.SetTag("messaging.message.partition_key_source", MapPartitionKeySource(keySource));

        return activity;
    }

    internal static void CompleteActivity(Activity? activity, string outcome, Exception? exception = null)
    {
        if (activity is null)
            return;

        activity.SetTag("messaging.outcome", outcome);

        if (exception is not null)
            activity.SetStatus(ActivityStatusCode.Error, exception.Message);
    }

    internal static void RecordConsumerDuration(
        string consumerName,
        string topic,
        int? partition,
        string? schemaId,
        int? schemaVersion,
        string? contentType,
        ConsumerProcessingOutcome outcome,
        long startedAtTimestamp)
    {
        var elapsed = Stopwatch.GetElapsedTime(startedAtTimestamp).TotalMilliseconds;

        ConsumerProcessingDuration.Record(
            elapsed,
            KeyValuePair.Create<string, object?>("consumer", NormalizeLabel(consumerName)),
            KeyValuePair.Create<string, object?>("topic", NormalizeLabel(topic)),
            KeyValuePair.Create<string, object?>("partition", partition ?? -1),
            KeyValuePair.Create<string, object?>("schemaId", NormalizeLabel(schemaId)),
            KeyValuePair.Create<string, object?>("schemaVersion", schemaVersion ?? -1),
            KeyValuePair.Create<string, object?>("contentType", NormalizeLabel(contentType)),
            KeyValuePair.Create<string, object?>("outcome", outcome.ToString().ToLowerInvariant()));
    }

    internal static void RecordConsumerLag(string consumerName, string topic, int partition, long lag)
    {
        ConsumerLag.Record(
            lag,
            KeyValuePair.Create<string, object?>("consumer", NormalizeLabel(consumerName)),
            KeyValuePair.Create<string, object?>("topic", NormalizeLabel(topic)),
            KeyValuePair.Create<string, object?>("partition", partition));
    }

    internal static void RecordDeadLetter(
        string topic,
        int? partition,
        string reason,
        string? schemaId,
        int? schemaVersion,
        string? contentType,
        string deadLetterTopic)
    {
        ConsumerDeadLetters.Add(
            1,
            KeyValuePair.Create<string, object?>("topic", NormalizeLabel(topic)),
            KeyValuePair.Create<string, object?>("partition", partition ?? -1),
            KeyValuePair.Create<string, object?>("reason", NormalizeLabel(reason)),
            KeyValuePair.Create<string, object?>("schemaId", NormalizeLabel(schemaId)),
            KeyValuePair.Create<string, object?>("schemaVersion", schemaVersion ?? -1),
            KeyValuePair.Create<string, object?>("contentType", NormalizeLabel(contentType)),
            KeyValuePair.Create<string, object?>("dlqTopic", NormalizeLabel(deadLetterTopic)));
    }

    internal static void RecordProducerPublish(
        string topic,
        string schemaId,
        int schemaVersion,
        string? contentType,
        ProducerOrderingKeyMode partitionKeyMode,
        ProducerPartitionKeySource? keySource,
        ProducerPublishStatus status)
    {
        ProducerPublishes.Add(
            1,
            KeyValuePair.Create<string, object?>("topic", NormalizeLabel(topic)),
            KeyValuePair.Create<string, object?>("schemaId", NormalizeLabel(schemaId)),
            KeyValuePair.Create<string, object?>("schemaVersion", schemaVersion),
            KeyValuePair.Create<string, object?>("contentType", NormalizeLabel(contentType)),
            KeyValuePair.Create<string, object?>("partitionKeyMode", MapOrderingKeyMode(partitionKeyMode)),
            KeyValuePair.Create<string, object?>("keySource", MapPartitionKeySource(keySource)),
            KeyValuePair.Create<string, object?>("status", status.ToString().ToLowerInvariant()));
    }

    internal static void RecordConsumerIdempotency(
        string consumerName,
        string topic,
        IdempotencyClaimResult result)
    {
        ConsumerIdempotencyClaims.Add(
            1,
            KeyValuePair.Create<string, object?>("consumer", NormalizeLabel(consumerName)),
            KeyValuePair.Create<string, object?>("topic", NormalizeLabel(topic)),
            KeyValuePair.Create<string, object?>("result", MapIdempotencyResult(result)));
    }

    internal static void RecordConsumerIdempotencyStoreError(string consumerName, string topic)
    {
        ConsumerIdempotencyStoreErrors.Add(
            1,
            KeyValuePair.Create<string, object?>("consumer", NormalizeLabel(consumerName)),
            KeyValuePair.Create<string, object?>("topic", NormalizeLabel(topic)));
    }

    internal static void RecordConsumerRetryAttempt(
        string consumerName,
        string topic,
        ConsumerRetryAttemptOutcome outcome,
        bool resumed)
    {
        ConsumerRetryAttempts.Add(
            1,
            KeyValuePair.Create<string, object?>("consumer", NormalizeLabel(consumerName)),
            KeyValuePair.Create<string, object?>("topic", NormalizeLabel(topic)),
            KeyValuePair.Create<string, object?>("outcome", MapConsumerRetryAttemptOutcome(outcome)),
            KeyValuePair.Create<string, object?>("resumed", resumed));
    }

    internal static void RecordConsumerClientRetry(
        string consumerName,
        ConsumerClientOperation operation)
    {
        ConsumerClientRetries.Add(
            1,
            KeyValuePair.Create<string, object?>("consumer", NormalizeLabel(consumerName)),
            KeyValuePair.Create<string, object?>("operation", operation.ToString().ToLowerInvariant()));
    }

    internal static void RecordConsumerLifecycleTransition(
        string consumerName,
        KafkaConsumerLifecycleState state,
        string failureCategory)
    {
        ConsumerLifecycleTransitions.Add(
            1,
            KeyValuePair.Create<string, object?>("consumer", NormalizeLabel(consumerName)),
            KeyValuePair.Create<string, object?>("state", MapConsumerLifecycleState(state)),
            KeyValuePair.Create<string, object?>("failureCategory", NormalizeLabel(failureCategory)));
    }

    private static ActivityContext TryParseParent(string? traceParent)
    {
        if (string.IsNullOrWhiteSpace(traceParent))
            return default;

        return ActivityContext.TryParse(traceParent, null, out var context)
            ? context
            : default;
    }

    internal static string NormalizeLabel(string? value) => string.IsNullOrWhiteSpace(value)
        ? "unknown"
        : value.Trim().ToLowerInvariant();

    private static string MapIdempotencyResult(IdempotencyClaimResult result)
    {
        return result switch
        {
            IdempotencyClaimResult.Proceed => "proceed",
            IdempotencyClaimResult.AlreadyProcessed => "already_processed",
            IdempotencyClaimResult.InProgressOther => "in_progress_other",
            IdempotencyClaimResult.Takeover => "takeover",
            IdempotencyClaimResult.FailedSkip => "failed_skip",
            IdempotencyClaimResult.NoKey => "no_key",
            _ => "unknown"
        };
    }

    private static string MapOrderingKeyMode(ProducerOrderingKeyMode mode)
    {
        return mode switch
        {
            ProducerOrderingKeyMode.Null => "null",
            ProducerOrderingKeyMode.Resolved => "resolved",
            _ => "unknown"
        };
    }

    private static string MapPartitionKeySource(ProducerPartitionKeySource? source)
    {
        return source switch
        {
            ProducerPartitionKeySource.Rule => "rule",
            ProducerPartitionKeySource.Override => "override",
            _ => "unknown"
        };
    }

    private static string MapConsumerRetryAttemptOutcome(ConsumerRetryAttemptOutcome outcome)
    {
        return outcome switch
        {
            ConsumerRetryAttemptOutcome.Recorded => "recorded",
            ConsumerRetryAttemptOutcome.Cleared => "cleared",
            ConsumerRetryAttemptOutcome.ClearFailed => "clear_failed",
            ConsumerRetryAttemptOutcome.StoreError => "store_error",
            _ => "unknown"
        };
    }

    private static string MapConsumerLifecycleState(KafkaConsumerLifecycleState state)
    {
        return state switch
        {
            KafkaConsumerLifecycleState.Running => "running",
            KafkaConsumerLifecycleState.Degraded => "degraded",
            KafkaConsumerLifecycleState.Restarting => "restarting",
            KafkaConsumerLifecycleState.Stopped => "stopped",
            _ => "unknown"
        };
    }
}
