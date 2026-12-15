using System.Globalization;

namespace Infrastructure.Messaging.Kafka;

/// <summary>
/// Produces dead-letter records to Kafka for failed or unknown events.
/// </summary>
public sealed class KafkaDeadLetterQueueProducer : IDeadLetterQueueProducer, IDisposable
{
    private readonly IProducer<Null, byte[]> _producer;
    private readonly JsonSerializerOptions _serializerOptions;
    private readonly ILogger<KafkaDeadLetterQueueProducer> _logger;
    private readonly TimeSpan _flushTimeout;
    private readonly EventEnvelopeHeaderNames _headerNames;

    public KafkaDeadLetterQueueProducer(
        IOptions<KafkaSettings> settings,
        ILogger<KafkaDeadLetterQueueProducer> logger,
        KafkaClientConfigFactory configFactory,
        EventEnvelopeProfile envelopeProfile,
        IOptions<JsonSerializerOptions>? serializerOptions = null,
        KafkaProducerFactory? producerFactory = null)
    {
        _logger = logger;
        _headerNames = (envelopeProfile ?? throw new ArgumentNullException(nameof(envelopeProfile))).Headers;
        _serializerOptions = serializerOptions?.Value ?? new JsonSerializerOptions(JsonSerializerDefaults.Web);

        producerFactory ??= config => new ProducerBuilder<Null, byte[]>(config).Build();

        var kafkaSettings = settings.Value;
        _flushTimeout = kafkaSettings.DeadLetterFlushTimeout > TimeSpan.Zero
            ? kafkaSettings.DeadLetterFlushTimeout
            : TimeSpan.FromSeconds(10);

        var config = configFactory.CreateDeadLetterProducerConfig(kafkaSettings);

        _producer = producerFactory(config);
    }

    public async Task ProduceAsync(DeadLetterRecord record, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(record);

        var deliveryIdentity = record.Metadata.DeliveryIdentity;
        var sourceTopic = deliveryIdentity.DestinationKey;
        var dlqTopic = string.IsNullOrWhiteSpace(record.DeadLetterDestination)
            ? $"{sourceTopic}.dlq"
            : record.DeadLetterDestination!;
        var deliveryPosition = ParseDeliveryPosition(deliveryIdentity.StableDeliveryKey);
        var payload = JsonSerializer.SerializeToUtf8Bytes(record, _serializerOptions);

        var headers = new Headers
        {
            new("x-original-topic", Encoding.UTF8.GetBytes(sourceTopic)),
            new("x-deadletter-reason", Encoding.UTF8.GetBytes(record.Metadata.Reason.ToString())),
            new(
                "x-deadletter-failed-at-utc",
                Encoding.UTF8.GetBytes(record.Metadata.FailedAtUtc.ToString("O", CultureInfo.InvariantCulture)))
        };

        if (deliveryPosition.Partition is { } partition)
        {
            headers.Add("x-original-partition", Encoding.UTF8.GetBytes(partition.ToString(CultureInfo.InvariantCulture)));
        }

        if (deliveryPosition.Offset is { } offset)
        {
            headers.Add("x-original-offset", Encoding.UTF8.GetBytes(offset.ToString(CultureInfo.InvariantCulture)));
        }

        foreach (var header in record.Headers)
        {
            headers.Add(header.Key, header.Value is null ? null : Encoding.UTF8.GetBytes(header.Value));
        }

        var deliveryResult = await _producer.ProduceAsync(
            dlqTopic,
            new Message<Null, byte[]>
            {
                Value = payload,
                Headers = headers
            },
            ct);

        if (deliveryResult.Status is not PersistenceStatus.Persisted)
        {
            throw new InvalidOperationException(
                $"Failed to dead-letter message from topic '{sourceTopic}' to '{dlqTopic}' (status: {deliveryResult.Status}).");
        }

        var schemaId = record.Headers.GetValue(_headerNames.SchemaId);
        var schemaVersion = TryParseSchemaVersion(record.Headers.GetValue(_headerNames.SchemaVersion));
        var contentType = record.Headers.GetValue(_headerNames.ContentType);

        KafkaTelemetry.RecordDeadLetter(
            sourceTopic,
            deliveryPosition.Partition,
            record.Metadata.Reason.ToString(),
            schemaId,
            schemaVersion,
            contentType,
            dlqTopic);

        _logger.LogWarning(
            "Dead-lettered Kafka message from {Topic} partition {Partition} offset {Offset} to {DlqTopic} (reason: {Reason}, schemaId: {SchemaId}, schemaVersion: {SchemaVersion}, contentType: {ContentType})",
            sourceTopic,
            deliveryPosition.Partition,
            deliveryPosition.Offset,
            dlqTopic,
            record.Metadata.Reason,
            schemaId ?? "<unknown>",
            schemaVersion,
            contentType ?? "<unknown>");
    }

    public void Dispose()
    {
        try
        {
            var remaining = _producer.Flush(_flushTimeout);

            if (remaining > 0)
            {
                _logger.LogWarning(
                    "Dead-letter producer flush timed out after {FlushTimeout}; {Remaining} message(s) not delivered.",
                    _flushTimeout,
                    remaining);
            }
            else
            {
                _logger.LogDebug(
                    "Dead-letter producer flushed successfully within {FlushTimeout}.",
                    _flushTimeout);
            }
        }
        catch (Exception exception)
        {
            _logger.LogError(
                exception,
                "Dead-letter producer flush failed after waiting {FlushTimeout}. Pending messages may be lost.",
                _flushTimeout);
        }
        finally
        {
            _producer.Dispose();
            GC.SuppressFinalize(this);
        }
    }

    private static int? TryParseSchemaVersion(string? rawVersion)
    {
        return int.TryParse(rawVersion, out var parsed) ? parsed : null;
    }

    private static KafkaDeliveryPosition ParseDeliveryPosition(string stableDeliveryKey)
    {
        var separatorIndex = stableDeliveryKey.IndexOf(':', StringComparison.Ordinal);
        if (separatorIndex <= 0 || separatorIndex == stableDeliveryKey.Length - 1)
            return new KafkaDeliveryPosition(null, null);

        return int.TryParse(
                stableDeliveryKey.AsSpan(0, separatorIndex),
                NumberStyles.Integer,
                CultureInfo.InvariantCulture,
                out var partition)
            && long.TryParse(
                stableDeliveryKey.AsSpan(separatorIndex + 1),
                NumberStyles.Integer,
                CultureInfo.InvariantCulture,
                out var offset)
                ? new KafkaDeliveryPosition(partition, offset)
                : new KafkaDeliveryPosition(null, null);
    }

    private readonly record struct KafkaDeliveryPosition(int? Partition, long? Offset);
}
