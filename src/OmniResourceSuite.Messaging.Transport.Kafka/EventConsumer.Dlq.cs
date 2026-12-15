// Dead-letter routing and sensitive payload handling for Kafka events.
namespace Infrastructure.Messaging.Kafka;

/// <inheritdoc />
public sealed partial class EventConsumer
{
    private async Task DeadLetterAsync(
        ConsumeResult<Ignore, byte[]> result,
        ConsumerFailureCategory category,
        IReadOnlyDictionary<string, string?> headers,
        string deadLetterTopic,
        CancellationToken ct)
    {
        if (!_recoveryManifest.Topics.TryGetValue(result.Topic, out var descriptor))
            throw new InvalidOperationException(
                $"Kafka source topic '{result.Topic}' has no generated recovery policy.");

        var reason = MapReason(category);
        var deliveryIdentity = TransportDeliveryIdentity.Create(
            KafkaTransportBindingModule.TransportName,
            Name,
            result.Topic,
            $"{result.Partition.Value}:{result.Offset.Value}");
        var metadata = new DeadLetterMetadata(
            deliveryIdentity,
            reason,
            CreateRedactedFailureDescription(reason),
            _timeProvider.GetUtcNow());

        var payload = result.Message.Value ?? ReadOnlyMemory<byte>.Empty;

        if (descriptor.Recovery.DlqPolicy is DlqRecoveryPolicy.DX)
            throw new InvalidOperationException(
                $"Kafka source topic '{result.Topic}' is blocked by unresolved DX recovery ownership.");

        if (descriptor.Recovery.DlqPolicy is DlqRecoveryPolicy.D0)
        {
            var durableRecord = new DeadLetterRecord(metadata, headers, payload, null, deadLetterTopic);
            var admission = await _durableDeadLetterArchive.AdmitAsync(durableRecord, ct);

            if (admission.SourceDeliveryMayComplete is false)
                throw new InvalidOperationException(
                    $"D0 reservation '{admission.ArchiveIdentity}' for source topic '{result.Topic}' is quarantined.");

            _logger.LogWarning(
                "[{Consumer}] admitted D0 dead-letter envelope from {Topic} partition {Partition} offset {Offset} as {ArchiveIdentity} ({State}); external archive verification and Kafka DLQ publication will reconcile independently.",
                Name,
                result.Topic,
                result.Partition.Value,
                result.Offset.Value,
                admission.ArchiveIdentity,
                admission.State);
            return;
        }

        string? blobPointer = null;

        if (descriptor.IsSensitive && payload.Length > 0)
        {
            try
            {
                blobPointer = await _sensitivePayloadStore.StoreAsync(result.Topic, payload, ct);

                if (blobPointer is null)
                    LogSensitivePayloadStoreFailure(result, headers, category, "store returned null");
            }
            catch (Exception storeException)
            {
                LogSensitivePayloadStoreFailure(result, headers, category, "store threw an exception", storeException);
            }

            payload = ReadOnlyMemory<byte>.Empty;
        }

        var record = new DeadLetterRecord(metadata, headers, payload, blobPointer, deadLetterTopic);

        await _deadLetterQueueProducer.ProduceAsync(record, ct);
    }

    private static string CreateRedactedFailureDescription(
        DeadLetterReasonCategory reason)
    {
        return $"{reason}; failure details redacted. Use correlation metadata with protected telemetry.";
    }

    private void LogSensitivePayloadStoreFailure(
        ConsumeResult<Ignore, byte[]> result,
        IReadOnlyDictionary<string, string?> headers,
        ConsumerFailureCategory category,
        string reason,
        Exception? exception = null)
    {
        var eventId = headers.GetValue(_headerNames.EventId);
        var schema = headers.GetValue(_headerNames.SchemaId);
        var schemaVersion = headers.GetValue(_headerNames.SchemaVersion);
        var contentType = headers.GetValue(_headerNames.ContentType);
        var correlationId = headers.GetValue(_headerNames.CorrelationId);
        var traceParent = headers.GetValue(_headerNames.TraceParent);

        _logger.LogError(
            exception,
            "[{Consumer}] failed to persist sensitive payload for dead-lettered message on {Topic} partition {Partition} offset {Offset} (eventId: {EventId}, schemaId: {SchemaId} v{SchemaVersion}, contentType: {ContentType}, correlationId: {CorrelationId}, traceparent: {TraceParent}) failure category: {Category}; payload dropped ({Reason}).",
            Name,
            result.Topic,
            result.Partition.Value,
            result.Offset.Value,
            eventId,
            schema,
            schemaVersion,
            contentType,
            correlationId,
            traceParent,
            category,
            reason);
    }

    private string ResolveDeadLetterTopic(string topic)
    {
        if (!string.IsNullOrWhiteSpace(_deadLetterTopicName))
            return _deadLetterTopicName!;

        if (_recoveryManifest.Topics.TryGetValue(topic, out var descriptor))
            return descriptor.DeadLetterTopic;

        return topic.EndsWith(".dlq", StringComparison.Ordinal)
            ? topic
            : $"{topic}.dlq";
    }

    private static DeadLetterReasonCategory MapReason(ConsumerFailureCategory category)
    {
        return category switch
        {
            ConsumerFailureCategory.UnknownSchema => DeadLetterReasonCategory.UnknownSchema,
            ConsumerFailureCategory.CodecMismatch => DeadLetterReasonCategory.CodecMismatch,
            ConsumerFailureCategory.Decode => DeadLetterReasonCategory.DecodeFailed,
            ConsumerFailureCategory.Validation => DeadLetterReasonCategory.ValidationFailed,
            ConsumerFailureCategory.TransientInfrastructure => DeadLetterReasonCategory.TransientInfrastructure,
            ConsumerFailureCategory.Handler => DeadLetterReasonCategory.HandlerFailed,
            _ => DeadLetterReasonCategory.HandlerFailed
        };
    }
}
