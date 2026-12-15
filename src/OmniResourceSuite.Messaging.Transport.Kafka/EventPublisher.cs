namespace Infrastructure.Messaging.Kafka;

public delegate IProducer<Null, byte[]> KafkaProducerFactory(ProducerConfig config);

public delegate IProducer<string, byte[]> KafkaKeyedProducerFactory(ProducerConfig config);

/// <summary>
/// Publishes events to Kafka with schema-aware routing and envelope normalization.
/// </summary>
public class EventPublisher : ITransportAdapter, IDisposable
{
    private readonly ProducerConfig _baseProducerConfig;
    private readonly ConcurrentDictionary<ProducerConfigKey, IProducer<string, byte[]>> _configuredProducers = new();
    private readonly ProducerConfigKey _defaultProducerKey;
    private readonly ILogger<EventPublisher> _logger;
    private readonly KafkaKeyedProducerFactory _producerFactory;
    private readonly IReadOnlyDictionary<string, ProducerPlan> _producerPlans;
    private readonly bool _strictEventId;
    private readonly bool _strictTopology;
    private int disposeState;

    public EventPublisher(
        IOptions<KafkaSettings> settings,
        ILogger<EventPublisher> log,
        KafkaClientConfigFactory configFactory,
        IEventRouteCatalog routeCatalog,
        IKafkaTransportManifest transportManifest,
        KafkaKeyedProducerFactory? producerFactory = null)
    {
        _logger = log;
        _producerFactory = producerFactory ?? (config => new ProducerBuilder<string, byte[]>(config).Build());

        var kafkaSettings = settings.Value;
        _strictEventId = kafkaSettings.StrictEventId
            ?? throw new InvalidOperationException("StrictEventId must be initialized by configuration.");
        _strictTopology = kafkaSettings.StrictTopology
            ?? throw new InvalidOperationException("StrictTopology must be initialized by configuration.");

        _baseProducerConfig = configFactory.CreateProducerConfig(kafkaSettings);
        _defaultProducerKey = ProducerConfigKey.FromConfig(_baseProducerConfig);
        _producerPlans = BuildProducerPlans(
            kafkaSettings.Producers,
            kafkaSettings.ProducerDefaults,
            _baseProducerConfig,
            _strictTopology,
            routeCatalog,
            transportManifest,
            log);
    }

    public string Name => KafkaTransportBindingModule.TransportName;

    public TransportCapabilities GetCapabilities(TransportBindingSnapshot binding)
    {
        ArgumentNullException.ThrowIfNull(binding);

        if (!string.Equals(binding.TransportName, Name, StringComparison.OrdinalIgnoreCase))
            throw new InvalidOperationException(
                $"Kafka adapter cannot resolve transport binding '{binding.TransportName}/{binding.BindingVersion}'.");

        return KafkaTransportBindingModule.Capabilities;
    }

    public async Task PublishAsync(
        OutboundTransportMessage outboundEvent,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(outboundEvent);

        if (!string.Equals(outboundEvent.Binding.TransportName, Name, StringComparison.OrdinalIgnoreCase))
            throw new InvalidOperationException(
                $"Kafka adapter cannot publish binding for transport '{outboundEvent.Binding.TransportName}'.");

        if (outboundEvent.EventId == Guid.Empty)
            HandleMissingEventId(outboundEvent.ContractId);

        var capabilities = GetCapabilities(outboundEvent.Binding);
        if (outboundEvent.Payload.Length > capabilities.MaximumMessageSizeBytes)
            throw new MessageTooLargeEventPublishingException(
                KafkaTransportBindingModule.TransportName,
                outboundEvent.Payload.Length,
                capabilities.MaximumMessageSizeBytes);

        var normalizedEvent = outboundEvent;

        ValidateProducerPlan(normalizedEvent, normalizedEvent.ContractId);

        var producerConfigKey = ResolveProducerConfigKey(normalizedEvent.ContractId);
        var producer = GetOrCreateProducer(producerConfigKey);
        var partitionKey = normalizedEvent.OrderingKey;

        var message = new Message<string, byte[]>
        {
            Value = normalizedEvent.Payload.ToArray(),
            Headers = BuildHeaders(normalizedEvent.Headers)
        };

        ProducerOrderingKeyMode partitionKeyMode;
        ProducerPartitionKeySource? keySource;

        if (partitionKey is not null)
        {
            message.Key = partitionKey;
            partitionKeyMode = ProducerOrderingKeyMode.Resolved;
            keySource = ProducerPartitionKeySource.Rule;
        }
        else
        {
            partitionKeyMode = ProducerOrderingKeyMode.Null;
            keySource = null;
        }

        _logger.LogDebug(
            "Publishing event {SchemaId} v{Version} to {Topic} with content type {ContentType} (partitionKeyMode: {OrderingKeyMode}, keySource: {KeySource})",
            normalizedEvent.ContractId,
            normalizedEvent.ContractVersion,
            normalizedEvent.Binding.Destination,
            normalizedEvent.ContentType,
            partitionKeyMode,
            keySource);

        using var activity = KafkaTelemetry.StartProducerActivity(normalizedEvent, partitionKeyMode, keySource);

        try
        {
            var deliveryResult = await producer.ProduceAsync(normalizedEvent.Binding.Destination, message, ct);

            if (deliveryResult.Status is PersistenceStatus.Persisted)
            {
                KafkaTelemetry.RecordProducerPublish(
                    normalizedEvent.Binding.Destination,
                    normalizedEvent.ContractId,
                    normalizedEvent.ContractVersion,
                    normalizedEvent.ContentType,
                    partitionKeyMode,
                    keySource,
                    ProducerPublishStatus.Persisted);
                KafkaTelemetry.CompleteActivity(activity, ProducerPublishStatus.Persisted.ToString());
                _logger.LogDebug(
                    "Published event {SchemaId} v{Version} to {Topic} at {Offset} (partitionKeyMode: {OrderingKeyMode}, keySource: {KeySource})",
                    normalizedEvent.ContractId,
                    normalizedEvent.ContractVersion,
                    deliveryResult.Topic,
                    deliveryResult.TopicPartitionOffset,
                    partitionKeyMode,
                    keySource);
                return;
            }

            var status = deliveryResult.Status;
            var errorMessage = $"Delivery failed for contract '{normalizedEvent.ContractId}' with status '{status}'.";

            KafkaTelemetry.RecordProducerPublish(
                normalizedEvent.Binding.Destination,
                normalizedEvent.ContractId,
                normalizedEvent.ContractVersion,
                normalizedEvent.ContentType,
                partitionKeyMode,
                keySource,
                ProducerPublishStatus.NotPersisted);
            KafkaTelemetry.CompleteActivity(activity, ProducerPublishStatus.NotPersisted.ToString());

            _logger.LogError(
                "Kafka publish failed for schema {SchemaId} v{Version} to {Topic} with status {Status} (partitionKeyMode: {OrderingKeyMode}, keySource: {KeySource})",
                normalizedEvent.ContractId,
                normalizedEvent.ContractVersion,
                normalizedEvent.Binding.Destination,
                status,
                partitionKeyMode,
                keySource);

            throw new TransientEventPublishingException(errorMessage);
        }
        catch (TransientEventPublishingException)
        {
            throw;
        }
        catch (PermanentEventPublishingException)
        {
            throw;
        }
        catch (ProduceException<string, byte[]> exception)
        {
            KafkaTelemetry.RecordProducerPublish(
                normalizedEvent.Binding.Destination,
                normalizedEvent.ContractId,
                normalizedEvent.ContractVersion,
                normalizedEvent.ContentType,
                partitionKeyMode,
                keySource,
                ProducerPublishStatus.Exception);
            KafkaTelemetry.CompleteActivity(activity, ProducerPublishStatus.Exception.ToString(), exception);
            _logger.LogError(
                exception,
                "Kafka publish exception for schema {SchemaId} v{Version} to {Topic}: {Reason} (partitionKeyMode: {OrderingKeyMode}, keySource: {KeySource})",
                normalizedEvent.ContractId,
                normalizedEvent.ContractVersion,
                normalizedEvent.Binding.Destination,
                exception.Error.Reason,
                partitionKeyMode,
                keySource);
            EvictFatalProducer(producerConfigKey, producer, exception.Error);
            throw CreatePublishingException(normalizedEvent, exception);
        }
        catch (KafkaException exception)
        {
            KafkaTelemetry.RecordProducerPublish(
                normalizedEvent.Binding.Destination,
                normalizedEvent.ContractId,
                normalizedEvent.ContractVersion,
                normalizedEvent.ContentType,
                partitionKeyMode,
                keySource,
                ProducerPublishStatus.Exception);
            KafkaTelemetry.CompleteActivity(activity, ProducerPublishStatus.Exception.ToString(), exception);
            _logger.LogError(
                exception,
                "Kafka publish exception for schema {SchemaId} v{Version} to {Topic}: {Reason} (partitionKeyMode: {OrderingKeyMode}, keySource: {KeySource})",
                normalizedEvent.ContractId,
                normalizedEvent.ContractVersion,
                normalizedEvent.Binding.Destination,
                exception.Error.Reason,
                partitionKeyMode,
                keySource);
            EvictFatalProducer(producerConfigKey, producer, exception.Error);
            throw CreatePublishingException(normalizedEvent, exception);
        }
        catch (Exception exception)
        {
            KafkaTelemetry.RecordProducerPublish(
                normalizedEvent.Binding.Destination,
                normalizedEvent.ContractId,
                normalizedEvent.ContractVersion,
                normalizedEvent.ContentType,
                partitionKeyMode,
                keySource,
                ProducerPublishStatus.Exception);
            KafkaTelemetry.CompleteActivity(activity, ProducerPublishStatus.Exception.ToString(), exception);
            _logger.LogError(
                exception,
                "Kafka publish exception for schema {SchemaId} v{Version} to {Topic}: {Message} (partitionKeyMode: {OrderingKeyMode}, keySource: {KeySource})",
                normalizedEvent.ContractId,
                normalizedEvent.ContractVersion,
                normalizedEvent.Binding.Destination,
                exception.Message,
                partitionKeyMode,
                keySource);
            throw;
        }
    }

    private static Exception CreatePublishingException(
        OutboundTransportMessage outboundEvent,
        KafkaException exception)
    {
        var message =
            $"Kafka publish failed for contract '{outboundEvent.ContractId}' on destination '{outboundEvent.Binding.Destination}': {exception.Error.Reason}.";

        return IsTransientProducerError(exception.Error)
            ? new TransientEventPublishingException(message, exception)
            : new PermanentEventPublishingException(message, exception);
    }

    private static bool IsTransientProducerError(Error error)
    {
        if (error.IsFatal)
            return true;

        var isTransientCode = error.Code is ErrorCode.Local_AllBrokersDown
            or ErrorCode.Local_MsgTimedOut
            or ErrorCode.Local_QueueFull
            or ErrorCode.Local_Retry
            or ErrorCode.Local_TimedOut
            or ErrorCode.Local_TimedOutQueue
            or ErrorCode.Local_Transport
            or ErrorCode.Local_UnknownBroker
            or ErrorCode.Local_UnknownTopic
            or ErrorCode.BrokerNotAvailable
            or ErrorCode.EligibleLeadersNotAvailable
            or ErrorCode.LeaderNotAvailable
            or ErrorCode.NetworkException
            or ErrorCode.NotEnoughReplicas
            or ErrorCode.NotEnoughReplicasAfterAppend
            or ErrorCode.NotLeaderForPartition
            or ErrorCode.PreferredLeaderNotAvailable
            or ErrorCode.ReplicaNotAvailable
            or ErrorCode.RequestTimedOut
            or ErrorCode.StaleBrokerEpoch
            or ErrorCode.UnknownTopicOrPart;

        return isTransientCode || IsTransientProducerReason(error.Reason);
    }

    private static bool IsTransientProducerReason(string? reason)
    {
        if (string.IsNullOrWhiteSpace(reason))
            return false;

        return reason.Contains("producer ID", StringComparison.OrdinalIgnoreCase)
            || reason.Contains("connection refused", StringComparison.OrdinalIgnoreCase)
            || reason.Contains("broker not available", StringComparison.OrdinalIgnoreCase);
    }

    private void HandleMissingEventId(string schemaId)
    {
        var message = $"EventId is missing for schema '{schemaId}'.";

        if (_strictEventId)
            throw new InvalidOperationException(message);

        _logger.LogWarning(message);
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref disposeState, 1) is not 0)
            return;

        foreach (var producer in _configuredProducers.Values)
        {
            try
            {
                producer.Flush(TimeSpan.FromSeconds(10));
            }
            finally
            {
                producer.Dispose();
            }
        }

        GC.SuppressFinalize(this);
    }

    private static Headers BuildHeaders(IReadOnlyDictionary<string, string?> source)
    {
        var headers = new Headers();

        foreach (var (key, value) in source)
        {
            if (value is null)
            {
                headers.Add(key, null);
                continue;
            }

            headers.Add(key, Encoding.UTF8.GetBytes(value));
        }

        return headers;
    }

    private void ValidateProducerPlan(
        OutboundTransportMessage outboundEvent,
        string schemaId)
    {
        if (_producerPlans.Count is 0)
            return;

        if (_producerPlans.TryGetValue(schemaId, out var plan))
        {
            if (!string.Equals(plan.Topic, outboundEvent.Binding.Destination, StringComparison.Ordinal))
            {
                var mismatchMessage =
                    $"Contract '{schemaId}' is configured for destination '{plan.Topic}' but attempted '{outboundEvent.Binding.Destination}'.";

                if (_strictTopology)
                    throw new InvalidOperationException(mismatchMessage);

                _logger.LogWarning(mismatchMessage);
            }

            return;
        }

        var message = $"Producer settings missing for schemaId '{schemaId}'.";

        if (_strictTopology)
            throw new InvalidOperationException(message);

        _logger.LogWarning(message);
    }

    private ProducerConfigKey ResolveProducerConfigKey(string schemaId)
    {
        if (_producerPlans.TryGetValue(schemaId, out var plan))
            return plan.ConfigKey;

        return _defaultProducerKey;
    }

    private IProducer<string, byte[]> GetOrCreateProducer(ProducerConfigKey configKey)
    {
        return _configuredProducers.GetOrAdd(configKey, CreateProducer);

        IProducer<string, byte[]> CreateProducer(ProducerConfigKey key)
        {
            var config = new ProducerConfig(_baseProducerConfig)
            {
                CompressionType = key.CompressionType,
                LingerMs = key.LingerMs,
                QueueBufferingMaxMessages = key.QueueBufferingMaxMessages,
                QueueBufferingMaxKbytes = key.QueueBufferingMaxKbytes,
                MessageTimeoutMs = key.MessageTimeoutMs,
                MessageSendMaxRetries = key.MessageSendMaxRetries,
                RetryBackoffMs = key.RetryBackoffMs,
                MaxInFlight = key.MaxInFlight
            };

            if (!string.IsNullOrWhiteSpace(key.ClientId))
                config.ClientId = key.ClientId;

            if (key.BatchSize is > 0)
                config.BatchSize = key.BatchSize;

            return _producerFactory(config);
        }
    }

    private void EvictFatalProducer(
        ProducerConfigKey configKey,
        IProducer<string, byte[]> producer,
        Error error)
    {
        if (!error.IsFatal)
            return;

        var removed = ((ICollection<KeyValuePair<ProducerConfigKey, IProducer<string, byte[]>>>)_configuredProducers)
            .Remove(new KeyValuePair<ProducerConfigKey, IProducer<string, byte[]>>(configKey, producer));

        if (!removed)
            return;

        _logger.LogWarning(
            "Kafka producer for configuration {ProducerConfigKey} was evicted after fatal error {ErrorCode}.",
            configKey,
            error.Code);

        try
        {
            producer.Dispose();
        }
        catch (Exception exception)
        {
            _logger.LogWarning(
                exception,
                "Kafka producer disposal failed after fatal error {ErrorCode}.",
                error.Code);
        }
    }

    private static Dictionary<string, ProducerPlan> BuildProducerPlans(
        IEnumerable<ProducerSettings> producers,
        ProducerDefaults defaults,
        ProducerConfig baseConfig,
        bool strictTopology,
        IEventRouteCatalog routeCatalog,
        IKafkaTransportManifest transportManifest,
        ILogger logger)
    {
        ArgumentNullException.ThrowIfNull(defaults);
        ArgumentNullException.ThrowIfNull(baseConfig);

        var map = new Dictionary<string, ProducerPlan>(StringComparer.OrdinalIgnoreCase);
        var failures = new List<string>();

        foreach (var producer in producers)
        {
            var producerName = string.IsNullOrWhiteSpace(producer.Name)
                ? producer.SchemaId ?? "<unknown>"
                : producer.Name;

            if (string.IsNullOrWhiteSpace(producer.SchemaId))
            {
                failures.Add($"Producer '{producerName}' is missing a SchemaId; cannot resolve topic.");
                continue;
            }

            if (!routeCatalog.TryGetRouteForSchema(producer.SchemaId, out _))
            {
                failures.Add($"Producer '{producerName}' schemaId '{producer.SchemaId}' has no registered logical route.");
                continue;
            }

            if (!transportManifest.SchemaDestinations.TryGetValue(producer.SchemaId, out var topic))
            {
                failures.Add($"Producer '{producerName}' schemaId '{producer.SchemaId}' has no Kafka destination binding.");
                continue;
            }

            map[producer.SchemaId] = new ProducerPlan(
                topic,
                ProducerConfigKey.FromSettings(producer, defaults, baseConfig));
        }

        if (failures.Count > 0)
        {
            var message = $"Kafka producer topic resolution failed: {string.Join("; ", failures)}";

            if (strictTopology)
                throw new InvalidOperationException(message);

            logger.LogWarning(message);
        }

        return map;
    }

    private readonly record struct ProducerConfigKey(
        CompressionType CompressionType,
        double LingerMs,
        int? BatchSize,
        string? ClientId,
        int? QueueBufferingMaxMessages,
        int? QueueBufferingMaxKbytes,
        int? MessageTimeoutMs,
        int? MessageSendMaxRetries,
        int? RetryBackoffMs,
        int? MaxInFlight)
    {
        public static ProducerConfigKey FromConfig(ProducerConfig config)
        {
            ArgumentNullException.ThrowIfNull(config);

            var compression = config.CompressionType ?? CompressionType.Lz4;
            var lingerMs = config.LingerMs ?? 0;
            return new ProducerConfigKey(
                compression,
                lingerMs,
                NormalizePositive(config.BatchSize),
                NormalizeOptionalString(config.ClientId),
                NormalizePositive(config.QueueBufferingMaxMessages),
                NormalizePositive(config.QueueBufferingMaxKbytes),
                NormalizePositive(config.MessageTimeoutMs),
                NormalizePositive(config.MessageSendMaxRetries),
                NormalizePositive(config.RetryBackoffMs),
                NormalizePositive(config.MaxInFlight));
        }

        public static ProducerConfigKey FromSettings(
            ProducerSettings settings,
            ProducerDefaults defaults,
            ProducerConfig baseConfig)
        {
            ArgumentNullException.ThrowIfNull(settings);
            ArgumentNullException.ThrowIfNull(defaults);
            ArgumentNullException.ThrowIfNull(baseConfig);

            var options = settings.ResolveClientOptions(defaults, baseConfig);

            return new ProducerConfigKey(
                options.CompressionType,
                options.LingerMs,
                NormalizePositive(options.BatchSize),
                NormalizeOptionalString(options.ClientId),
                NormalizePositive(options.QueueBufferingMaxMessages),
                NormalizePositive(options.QueueBufferingMaxKbytes),
                NormalizePositive(options.MessageTimeoutMs),
                NormalizePositive(options.MessageSendMaxRetries),
                NormalizePositive(options.RetryBackoffMs),
                NormalizePositive(options.MaxInFlight));
        }

        private static int? NormalizePositive(int? value)
        {
            return value is > 0 ? value : null;
        }

        private static string? NormalizeOptionalString(string? value)
        {
            return string.IsNullOrWhiteSpace(value) ? null : value.Trim();
        }
    }

    private sealed record ProducerPlan(string Topic, ProducerConfigKey ConfigKey);
}
