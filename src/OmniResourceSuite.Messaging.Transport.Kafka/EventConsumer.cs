// Core consumer wiring, lifecycle, and commit handling for Kafka events.
using Microsoft.Extensions.DependencyInjection;

namespace Infrastructure.Messaging.Kafka;

public delegate IConsumer<Ignore, byte[]> KafkaConsumerFactory(ConsumerConfig config);

/// <summary>
/// Consumes Kafka messages, unwraps events, and dispatches them to handlers.
/// </summary>
public sealed partial class EventConsumer : IEventConsumer
{
    private readonly IConsumer<Ignore, byte[]> _consumer;
    private readonly ILogger<EventConsumer> _logger;
    private readonly TaskCompletionSource _fatalConsumerError = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly CancellationTokenSource _fatalConsumerCancellation = new();
    private readonly KafkaClientConfigFactory _configFactory;
    private readonly IInboundEventDecoder _decoder;
    private readonly IEventDispatcher _dispatcher;
    private readonly IInboundMessageProcessor _inboundProcessor;
    private readonly IReadOnlyList<string> _topics;
    private readonly HashSet<string> _configuredSchemaIds;
    private readonly IConsumerFailureClassifier _failureClassifier;
    private readonly IConsumerFailurePolicy _failurePolicy;
    private readonly IDeadLetterQueueProducer _deadLetterQueueProducer;
    private readonly ISensitivePayloadStore _sensitivePayloadStore;
    private readonly IDurableDeadLetterArchive _durableDeadLetterArchive;
    private readonly IIdempotencyKeyResolver _idempotencyKeyResolver;
    private readonly IdempotencyOptions _idempotencyOptions;
    private readonly IGuidGenerator _guidGenerator;
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly TimeProvider _timeProvider;
    private readonly Action<string>? _consumeLoopStarted;
    private readonly Action<string, IReadOnlyCollection<TopicPartition>>? _partitionsAssigned;
    private readonly Func<int, TimeSpan> _transientConsumeDelay;
    private readonly ConsumerCommitOptions _commitOptions;
    private readonly BufferedOffsetCommitter _commitBuffer;
    private readonly List<TopicPartitionOffset> _pendingRetryAttemptClears = [];
    private readonly TimeSpan _commitFlushInterval;
    private readonly int _maxProcessingAttempts;
    private readonly string? _deadLetterTopicName;
    private readonly string _idempotencyOwnerId;
    private readonly string _consumerGroupId;
    private readonly IEventRouteCatalog _routeCatalog;
    private readonly IKafkaTransportManifest _transportManifest;
    private readonly IKafkaRecoveryManifest _recoveryManifest;
    private readonly IEventPayloadMetadataProbe _payloadMetadataProbe;
    private readonly EventEnvelopeHeaderNames _headerNames;

    public EventConsumer(
        ConsumerSettings consumerCfg,
        IOptions<KafkaSettings> settings,
        IInboundEventDecoder decoder,
        IEventDispatcher dispatcher,
        IInboundMessageProcessor inboundProcessor,
        ILogger<EventConsumer> logger,
        IConsumerFailureClassifier failureClassifier,
        IConsumerFailurePolicy failurePolicy,
        IDeadLetterQueueProducer deadLetterQueueProducer,
        ISensitivePayloadStore sensitivePayloadStore,
        IServiceScopeFactory scopeFactory,
        IIdempotencyKeyResolver idempotencyKeyResolver,
        IdempotencyOptions idempotencyOptions,
        IGuidGenerator guidGenerator,
        TimeProvider timeProvider,
        IEventRouteCatalog routeCatalog,
        IKafkaTransportManifest transportManifest,
        IKafkaRecoveryManifest recoveryManifest,
        IEventPayloadMetadataProbe payloadMetadataProbe,
        EventEnvelopeProfile envelopeProfile,
        KafkaClientConfigFactory configFactory,
        KafkaConsumerFactory? consumerFactory = null,
        Func<int, TimeSpan>? transientConsumeDelay = null,
        Action<string>? consumeLoopStarted = null,
        Action<string, IReadOnlyCollection<TopicPartition>>? partitionsAssigned = null,
        IDurableDeadLetterArchive? durableDeadLetterArchive = null)
    {
        _logger = logger;
        _decoder = decoder;
        _dispatcher = dispatcher;
        _inboundProcessor = inboundProcessor;
        _failureClassifier = failureClassifier;
        _failurePolicy = failurePolicy;
        _deadLetterQueueProducer = deadLetterQueueProducer;
        _sensitivePayloadStore = sensitivePayloadStore;
        _durableDeadLetterArchive = durableDeadLetterArchive ?? new UnavailableDurableDeadLetterArchive();
        _scopeFactory = scopeFactory;
        _idempotencyKeyResolver = idempotencyKeyResolver;
        _idempotencyOptions = idempotencyOptions;
        _guidGenerator = guidGenerator;
        _timeProvider = timeProvider;
        _routeCatalog = routeCatalog;
        _transportManifest = transportManifest;
        _recoveryManifest = recoveryManifest;
        _payloadMetadataProbe = payloadMetadataProbe;
        _headerNames = (envelopeProfile ?? throw new ArgumentNullException(nameof(envelopeProfile))).Headers;
        _consumeLoopStarted = consumeLoopStarted;
        _partitionsAssigned = partitionsAssigned;
        _configFactory = configFactory;
        _transientConsumeDelay = transientConsumeDelay ?? KafkaRetryDelay.Calculate;
        _idempotencyOwnerId = $"kafka-{_guidGenerator.Create():N}";

        var kafkaSettings = settings.Value;

        var configuredProcessingAttempts = consumerCfg.MaxProcessingAttempts.GetValueOrDefault(
            kafkaSettings.ConsumerDefaults.MaxProcessingAttempts);

        _maxProcessingAttempts = Math.Max(0, configuredProcessingAttempts);
        _deadLetterTopicName = consumerCfg.DeadLetterTopicName;
        Name = consumerCfg.Name;
        _consumerGroupId = consumerCfg.GroupId;
        _commitOptions = consumerCfg.ResolveCommitOptions(kafkaSettings.ConsumerDefaults);
        _commitBuffer = new BufferedOffsetCommitter(_commitOptions, _timeProvider, _logger, Name);
        _commitFlushInterval = ResolveCommitFlushInterval(_commitOptions);
        _configuredSchemaIds = consumerCfg.SchemaIds?.ToHashSet(StringComparer.OrdinalIgnoreCase) ?? [];

        var strictTopology = kafkaSettings.StrictTopology
            ?? throw new InvalidOperationException("StrictTopology must be initialized by configuration.");

        _topics = ResolveTopics(consumerCfg, strictTopology, routeCatalog, transportManifest, logger);

        consumerFactory ??= config => new ConsumerBuilder<Ignore, byte[]>(config)
            .SetPartitionsAssignedHandler(OnPartitionsAssigned)
            .SetPartitionsRevokedHandler(OnPartitionsRevoked)
            .SetPartitionsLostHandler(OnPartitionsLost)
            .SetErrorHandler(OnConsumerError)
            .Build();

        var config = _configFactory.CreateConsumerConfig(kafkaSettings, consumerCfg);

        _consumer = consumerFactory(config);
    }

    public string Name { get; }

    public Task StartConsumingAsync(CancellationToken ct)
    {
        if (_topics.Count is 0)
        {
            _logger.LogWarning("[{Name}] no topics resolved; skipping subscription.", Name);
            return Task.CompletedTask;
        }

        _consumer.Subscribe(_topics);
        _logger.LogInformation("[{Name}] subscribed to {Topics}", Name, string.Join(", ", _topics));

        return Task.Run(async () =>
        {
            using var fatalConsumerCancellation = _fatalConsumerCancellation;
            using var consumeCancellation = CancellationTokenSource.CreateLinkedTokenSource(ct, fatalConsumerCancellation.Token);
            var transientConsumeFailures = 0;

            try
            {
                NotifyConsumeLoopStarted();

                while (!ct.IsCancellationRequested)
                {
                    ThrowIfFatalConsumerError();

                    ConsumeResult<Ignore, byte[]>? result;

                    try
                    {
                        result = ConsumeNext(consumeCancellation.Token);
                        transientConsumeFailures = 0;
                    }
                    catch (ConsumeException exception)
                    {
                        var failure = _failureClassifier.Classify(exception);

                        if (failure.IsTransient)
                        {
                            var topic = exception.ConsumerRecord?.Topic ?? "<unknown>";
                            transientConsumeFailures++;
                            var delay = _transientConsumeDelay(transientConsumeFailures);
                            KafkaTelemetry.RecordConsumerClientRetry(Name, ConsumerClientOperation.Consume);

                            _logger.LogWarning(
                                exception,
                                "[{Name}] transient consume failure on {Topic}: {Reason}; retrying in {Delay}",
                                Name,
                                topic,
                                exception.Error.Reason,
                                delay);

                            await Task.Delay(delay, ct);
                            continue;
                        }

                        throw;
                    }

                    if (result is null)
                    {
                        ThrowIfFatalConsumerError();
                        await ClearCommittedRetryAttemptsAsync(_commitBuffer.FlushIfNeeded(_consumer), ct);
                        continue;
                    }

                    await ProcessAsync(result, ct);
                    ThrowIfFatalConsumerError();
                }
            }
            catch (OperationCanceledException)
            {
                ThrowIfFatalConsumerError();
            }
            finally
            {
                await ClearCommittedRetryAttemptsAsync(_commitBuffer.FlushAll(_consumer), CancellationToken.None);
                _consumer.Close();
            }
        }, ct);
    }

    private void NotifyConsumeLoopStarted()
    {
        if (_consumeLoopStarted is null)
            return;

        try
        {
            _consumeLoopStarted(Name);
        }
        catch (Exception exception)
        {
            _logger.LogWarning(exception, "[{Name}] consumer start observer threw.", Name);
        }
    }

    private void OnPartitionsAssigned(IConsumer<Ignore, byte[]> consumer, List<TopicPartition> partitions)
    {
        if (partitions is null || partitions.Count is 0)
            return;

        _logger.LogInformation(
            "[{Consumer}] assigned partitions: {Partitions}",
            Name,
            string.Join(", ", partitions.Select(partition => $"{partition.Topic}[{partition.Partition.Value}]")));

        if (_partitionsAssigned is null)
            return;

        try
        {
            _partitionsAssigned(Name, partitions);
        }
        catch (Exception exception)
        {
            _logger.LogWarning(exception, "[{Name}] consumer partition assignment observer threw.", Name);
        }
    }

    private void OnPartitionsRevoked(IConsumer<Ignore, byte[]> consumer, List<TopicPartitionOffset> partitions)
    {
        if (partitions is null || partitions.Count is 0)
            return;

        ClearCommittedRetryAttemptsAsync(_commitBuffer.FlushAll(_consumer), CancellationToken.None)
            .GetAwaiter()
            .GetResult();
        RemovePendingRetryAttemptClears(partitions);
    }

    private void OnPartitionsLost(IConsumer<Ignore, byte[]> consumer, List<TopicPartitionOffset> partitions)
    {
        if (partitions is null || partitions.Count is 0)
            return;

        _commitBuffer.Clear();
        RemovePendingRetryAttemptClears(partitions);
    }

    private void OnConsumerError(IConsumer<Ignore, byte[]> consumer, Error error)
    {
        if (error.IsFatal && !IsBenignStartupFatal(error))
        {
            var exception = new InvalidOperationException(
                $"Kafka consumer '{Name}' reported a fatal error ({error.Code}): {error.Reason}");

            _logger.LogCritical(exception, "[{Consumer}] Kafka consumer reported a fatal error.", Name);
            _fatalConsumerError.TrySetException(exception);
            _fatalConsumerCancellation.Cancel();
            // The callback runs inside native polling (and may run during Close).
            // Let that call unwind; the consume loop owns the single final Close.
            return;
        }

        _logger.LogDebug(
            "[{Consumer}] Kafka consumer error ({Code}): {Reason}",
            Name,
            error.Code,
            error.Reason);
    }

    private static bool IsBenignStartupFatal(Error error)
    {
        if (string.IsNullOrWhiteSpace(error.Reason))
            return false;

        return error.Reason.Contains("cluster id", StringComparison.OrdinalIgnoreCase)
            && error.Reason.Contains("initializing", StringComparison.OrdinalIgnoreCase);
    }

    private void ThrowIfFatalConsumerError()
    {
        if (_fatalConsumerError.Task.IsCompleted)       
            _fatalConsumerError.Task.GetAwaiter().GetResult();  
    }

    private static IReadOnlyList<string> ResolveTopics(
        ConsumerSettings consumerCfg,
        bool strictTopology,
        IEventRouteCatalog routeCatalog,
        IKafkaTransportManifest transportManifest,
        ILogger logger)
    {
        var topics = new HashSet<string>(StringComparer.Ordinal);
        var errors = new List<string>();

        if (string.IsNullOrWhiteSpace(consumerCfg.GroupId))
            errors.Add($"Consumer '{consumerCfg.Name}' is missing a GroupId.");

        if (consumerCfg.SchemaIds is not { Count: > 0 })
            errors.Add($"Consumer '{consumerCfg.Name}' must configure at least one schemaId.");

        foreach (var schemaId in consumerCfg.SchemaIds?.Distinct(StringComparer.OrdinalIgnoreCase) ?? [])
        {
            if (!routeCatalog.TryGetRouteForSchema(schemaId, out _))
            {
                errors.Add($"SchemaId '{schemaId}' configured for consumer '{consumerCfg.Name}' has no registered logical route.");
                continue;
            }

            if (!transportManifest.SchemaDestinations.TryGetValue(schemaId, out var destination))
            {
                errors.Add($"SchemaId '{schemaId}' configured for consumer '{consumerCfg.Name}' has no Kafka destination binding.");
                continue;
            }

            topics.Add(destination);
        }

        if (errors.Count > 0)
        {
            var message = $"Kafka consumer '{consumerCfg.Name}' topic resolution failed: {string.Join("; ", errors)}";

            if (strictTopology)
                throw new InvalidOperationException(message);

            logger.LogWarning(message);
        }

        return [.. topics];
    }

    private async Task CompleteOffsetAsync(ConsumeResult<Ignore, byte[]> result, CancellationToken ct)
    {
        if (_commitOptions.EnableAutoCommit)
        {
            await ClearRetryAttemptAsync(result.TopicPartitionOffset, ct);
            return;
        }

        TrackRetryAttemptClear(result);
        await ClearCommittedRetryAttemptsAsync(CommitOffset(result), ct);
    }

    private IReadOnlyList<TopicPartitionOffset> CommitOffset(ConsumeResult<Ignore, byte[]> result)
    {
        if (_commitOptions.EnableAutoCommit)
            return [];

        _commitBuffer.Track(result);
        return _commitBuffer.FlushIfNeeded(_consumer);
    }

    private ConsumeResult<Ignore, byte[]>? ConsumeNext(CancellationToken ct)
    {
        if (_commitOptions.EnableAutoCommit || _commitOptions.Interval == TimeSpan.Zero)
            return _consumer.Consume(ct);

        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        timeoutCts.CancelAfter(_commitFlushInterval);

        try
        {
            return _consumer.Consume(timeoutCts.Token);
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            return null;
        }
    }

    private static TimeSpan ResolveCommitFlushInterval(ConsumerCommitOptions options)
    {
        if (options.Interval <= TimeSpan.Zero)
            return Timeout.InfiniteTimeSpan;

        var maxIntervalMs = Math.Min(1000, options.Interval.TotalMilliseconds);
        var intervalMs = Math.Max(50, maxIntervalMs);
        return TimeSpan.FromMilliseconds(intervalMs);
    }
}
