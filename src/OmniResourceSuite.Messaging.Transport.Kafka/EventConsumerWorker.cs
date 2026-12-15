using Microsoft.Extensions.Hosting;

namespace Infrastructure.Messaging.Kafka;

/// <summary>
/// Hosted service that supervises registered event consumers.
/// </summary>
public sealed class EventConsumerWorker : BackgroundService
{
    private readonly IReadOnlyList<IEventConsumerFactory> _consumerFactories;
    private readonly KafkaConsumerLifecycleStore _lifecycleStore;
    private readonly IConsumerFailureClassifier _failureClassifier;
    private readonly ILogger<EventConsumerWorker> _logger;
    private readonly Func<int, TimeSpan> _restartDelay;

    public EventConsumerWorker(
        IEnumerable<IEventConsumerFactory> consumerFactories,
        KafkaConsumerLifecycleStore lifecycleStore,
        IConsumerFailureClassifier failureClassifier,
        ILogger<EventConsumerWorker> logger)
        : this(consumerFactories, lifecycleStore, failureClassifier, logger, CalculateRestartDelay)
    {
    }

    internal EventConsumerWorker(
        IEnumerable<IEventConsumerFactory> consumerFactories,
        KafkaConsumerLifecycleStore lifecycleStore,
        IConsumerFailureClassifier failureClassifier,
        ILogger<EventConsumerWorker> logger,
        Func<int, TimeSpan> restartDelay)
    {
        _consumerFactories = consumerFactories.ToArray();
        _lifecycleStore = lifecycleStore;
        _failureClassifier = failureClassifier;
        _logger = logger;
        _restartDelay = restartDelay;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var tasks = _consumerFactories
            .Select(factory => RunSupervisedConsumerAsync(factory, stoppingToken))
            .ToArray();

        _logger.LogInformation("Starting {Count} supervised Kafka consumer(s)", tasks.Length);
        await Task.WhenAll(tasks);
    }

    private async Task RunSupervisedConsumerAsync(
        IEventConsumerFactory consumerFactory,
        CancellationToken stoppingToken)
    {
        var restartAttempt = 0;

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var consumer = consumerFactory.CreateConsumer();
                var consumeTask = consumer.StartConsumingAsync(stoppingToken);
                _lifecycleStore.MarkRunning(consumerFactory.Name, restartAttempt);

                await consumeTask;

                if (stoppingToken.IsCancellationRequested)
                    break;

                _lifecycleStore.MarkStopped(consumerFactory.Name, restartAttempt);
                _logger.LogWarning(
                    "Kafka consumer {Consumer} stopped without host shutdown; supervisor will not restart a completed consumer task.",
                    consumerFactory.Name);

                return;
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception exception)
            {
                restartAttempt++;
                var failureCategory = ResolveFailureCategory(exception);
                _lifecycleStore.MarkDegraded(consumerFactory.Name, failureCategory, restartAttempt);

                var delay = _restartDelay(restartAttempt);
                _logger.LogError(
                    exception,
                    "Kafka consumer {Consumer} halted with failure category {FailureCategory}; restarting attempt {RestartAttempt} in {Delay}.",
                    consumerFactory.Name,
                    failureCategory,
                    restartAttempt,
                    delay);

                try
                {
                    await Task.Delay(delay, stoppingToken);
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    break;
                }

                _lifecycleStore.MarkRestarting(consumerFactory.Name, failureCategory, restartAttempt);
            }
        }

        _lifecycleStore.MarkStopped(consumerFactory.Name, restartAttempt);
    }

    private string ResolveFailureCategory(Exception exception)
    {
        try
        {
            return _failureClassifier.Classify(exception).Category.ToString();
        }
        catch (Exception classifierException)
        {
            _logger.LogWarning(
                classifierException,
                "Kafka consumer failure classifier threw while classifying supervisor failure.");
            return "Unclassified";
        }
    }

    private static TimeSpan CalculateRestartDelay(int attempt)
    {
        const double maximumSeconds = 60;
        var exponential = Math.Min(maximumSeconds, Math.Pow(2, Math.Max(0, attempt - 1)));
        var jitterFactor = 0.5 + Random.Shared.NextDouble();
        var delaySeconds = Math.Min(maximumSeconds, exponential * jitterFactor);

        return TimeSpan.FromSeconds(delaySeconds);
    }
}
