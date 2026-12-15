namespace Infrastructure.Messaging.Kafka.Configuration;

/// <summary>
/// Builds Kafka client configuration objects from application settings and secrets.
/// </summary>
public sealed class KafkaClientConfigFactory(
    ILogger<KafkaClientConfigFactory> logger,
    IKafkaCredentialSource? credentialSource = null)
{
    public ProducerConfig CreateProducerConfig(KafkaSettings settings)
        => CreateProducerConfigAsync(settings).GetAwaiter().GetResult();

    /// <summary>Builds the client configuration and resolves required credentials with cancellation.</summary>
    public async Task<ProducerConfig> CreateProducerConfigAsync(KafkaSettings settings, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(settings);
        KafkaClientCapabilityValidator.Validate(settings);

        var config = new ProducerConfig
        {
            Acks = Acks.All,
            AllowAutoCreateTopics = false,
            BootstrapServers = NormalizeBootstrapServers(settings.BootstrapServers),
            QueueBufferingMaxMessages = 100_000,
            QueueBufferingMaxKbytes = 1_048_576,
            Debug = settings.Debug,
            EnableIdempotence = true,
            MaxInFlight = 5,
            MessageSendMaxRetries = 5,
            MessageTimeoutMs = 120_000,
            RetryBackoffMs = 250
        };

        ApplyProducerDefaults(config, settings.ProducerDefaults);
        await ApplySecurityAsync(config, settings.Security, "Kafka producer", cancellationToken).ConfigureAwait(false);
        return config;
    }

    public ProducerConfig CreateDeadLetterProducerConfig(KafkaSettings settings)
        => CreateDeadLetterProducerConfigAsync(settings).GetAwaiter().GetResult();

    /// <summary>Builds the client configuration and resolves required credentials with cancellation.</summary>
    public async Task<ProducerConfig> CreateDeadLetterProducerConfigAsync(KafkaSettings settings, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(settings);
        KafkaClientCapabilityValidator.Validate(settings);

        var config = new ProducerConfig
        {
            Acks = Acks.All,
            AllowAutoCreateTopics = false,
            BootstrapServers = NormalizeBootstrapServers(settings.BootstrapServers),
            QueueBufferingMaxMessages = 100_000,
            QueueBufferingMaxKbytes = 1_048_576,
            Debug = settings.Debug,
            EnableIdempotence = true,
            MaxInFlight = 5,
            MessageSendMaxRetries = 3,
            MessageTimeoutMs = 120_000,
            RetryBackoffMs = 250
        };

        ApplyProducerDefaults(config, settings.ProducerDefaults);
        await ApplySecurityAsync(config, settings.Security, "Kafka dead-letter producer", cancellationToken).ConfigureAwait(false);
        return config;
    }

    public ConsumerConfig CreateConsumerConfig(KafkaSettings settings, ConsumerSettings consumer)
        => CreateConsumerConfigAsync(settings, consumer).GetAwaiter().GetResult();

    /// <summary>Builds the client configuration and resolves required credentials with cancellation.</summary>
    public async Task<ConsumerConfig> CreateConsumerConfigAsync(KafkaSettings settings, ConsumerSettings consumer, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(settings);
        ArgumentNullException.ThrowIfNull(consumer);
        KafkaClientCapabilityValidator.ValidateConsumer(consumer, settings.ConsumerDefaults);

        var commitOptions = consumer.ResolveCommitOptions(settings.ConsumerDefaults);
        var clientOptions = consumer.ResolveClientOptions(settings.ConsumerDefaults);

        var config = new ConsumerConfig
        {
            AllowAutoCreateTopics = false,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            BootstrapServers = NormalizeBootstrapServers(settings.BootstrapServers),
            Debug = settings.Debug,
            EnableAutoCommit = commitOptions.EnableAutoCommit,
            EnableAutoOffsetStore = clientOptions.EnableAutoOffsetStore,
            GroupId = consumer.GroupId
        };

        ApplyConsumerClientOptions(config, clientOptions);
        await ApplySecurityAsync(config, settings.Security, consumer.Name, cancellationToken).ConfigureAwait(false);
        return config;
    }

    public AdminClientConfig CreateAdminClientConfig(KafkaSettings settings)
        => CreateAdminClientConfigAsync(settings).GetAwaiter().GetResult();

    /// <summary>Builds the client configuration and resolves required credentials with cancellation.</summary>
    public async Task<AdminClientConfig> CreateAdminClientConfigAsync(KafkaSettings settings, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(settings);

        var config = new AdminClientConfig
        {
            BootstrapServers = NormalizeBootstrapServers(settings.BootstrapServers),
            Debug = settings.Debug
        };

        await ApplySecurityAsync(config, settings.Security, "Kafka admin", cancellationToken).ConfigureAwait(false);
        return config;
    }

    private async Task ApplySecurityAsync(ClientConfig config, KafkaSecuritySettings security, string clientName, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (security is null)
            throw new InvalidOperationException("Kafka security settings must be configured.");

        if (!security.UseTls)
        {
            if (!security.AllowPlaintext)
                throw new InvalidOperationException("Kafka connections must enable TLS. Set Kafka:Security:UseTls to true.");

            logger.LogWarning("Kafka TLS is disabled for {ClientName}; using PLAINTEXT/SASL_PLAINTEXT. Enable TLS in all non-test environments.", clientName);
            config.SecurityProtocol = security.UseSasl ? SecurityProtocol.SaslPlaintext : SecurityProtocol.Plaintext;
        }
        else
        {
            config.SecurityProtocol = security.UseSasl ? SecurityProtocol.SaslSsl : SecurityProtocol.Ssl;

            if (!string.IsNullOrWhiteSpace(security.SslCaLocation))
                config.SslCaLocation = security.SslCaLocation;
        }

        if (!security.UseSasl)
            return;

        var username = await ResolveCredentialAsync(security.SaslUsername, security.SaslUsernameSecret, cancellationToken).ConfigureAwait(false);
        var password = await ResolveCredentialAsync(security.SaslPassword, security.SaslPasswordSecret, cancellationToken).ConfigureAwait(false);
        cancellationToken.ThrowIfCancellationRequested();

        config.SaslMechanism = security.SaslMechanism;
        config.SaslUsername = username;
        config.SaslPassword = password;
    }

    private async Task<string> ResolveCredentialAsync(string? value, string? reference, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (!string.IsNullOrWhiteSpace(value))
            return value;

        if (string.IsNullOrWhiteSpace(reference) || credentialSource is null)
            throw new InvalidOperationException("Kafka SASL requires a username and password or a configured credential source.");

        try
        {
            // A synchronous caller may be blocking the provider's ambient context or task scheduler.
            await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
            cancellationToken.ThrowIfCancellationRequested();

            value = await credentialSource.ResolveAsync(reference, cancellationToken).WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw new OperationCanceledException("Kafka credential lookup was canceled.", cancellationToken);
        }
        catch (FormatException)
        {
            throw new InvalidOperationException("Kafka credential reference is invalid.");
        }
        catch (Exception)
        {
            // Provider exceptions can contain secret values and private reference paths.
            throw new InvalidOperationException("Kafka credential lookup failed.");
        }

        return !string.IsNullOrWhiteSpace(value)
            ? value
            : throw new InvalidOperationException("A required Kafka credential is unavailable.");
    }

    private static void ApplyProducerDefaults(ProducerConfig config, ProducerDefaults defaults)
    {
        ArgumentNullException.ThrowIfNull(config);
        ArgumentNullException.ThrowIfNull(defaults);

        config.CompressionType = defaults.CompressionType;
        config.LingerMs = defaults.LingerMs;

        if (!string.IsNullOrWhiteSpace(defaults.ClientId))
            config.ClientId = defaults.ClientId.Trim();

        if (defaults.BatchSize is > 0)
            config.BatchSize = defaults.BatchSize;

        if (defaults.QueueBufferingMaxMessages is > 0)
            config.QueueBufferingMaxMessages = defaults.QueueBufferingMaxMessages;

        if (defaults.QueueBufferingMaxKbytes is > 0)
            config.QueueBufferingMaxKbytes = defaults.QueueBufferingMaxKbytes;

        if (defaults.MessageTimeoutMs is > 0)
            config.MessageTimeoutMs = defaults.MessageTimeoutMs;

        if (defaults.MessageSendMaxRetries is > 0)
            config.MessageSendMaxRetries = defaults.MessageSendMaxRetries;

        if (defaults.RetryBackoffMs is > 0)
            config.RetryBackoffMs = defaults.RetryBackoffMs;

        if (defaults.MaxInFlight is > 0)
            config.MaxInFlight = defaults.MaxInFlight;
    }

    private static void ApplyConsumerClientOptions(ConsumerConfig config, ConsumerClientOptions options)
    {
        ArgumentNullException.ThrowIfNull(config);
        ArgumentNullException.ThrowIfNull(options);

        config.GroupProtocol = options.GroupProtocol;
        config.IsolationLevel = options.IsolationLevel;

        if (!string.IsNullOrWhiteSpace(options.GroupInstanceId))
            config.GroupInstanceId = options.GroupInstanceId;

        if (!string.IsNullOrWhiteSpace(options.GroupRemoteAssignor))
            config.GroupRemoteAssignor = options.GroupRemoteAssignor;

        if (options.PartitionAssignmentStrategy is { } partitionAssignmentStrategy)
            config.PartitionAssignmentStrategy = partitionAssignmentStrategy;

        if (options.SessionTimeoutMs is > 0)
            config.SessionTimeoutMs = options.SessionTimeoutMs;

        if (options.HeartbeatIntervalMs is > 0)
            config.HeartbeatIntervalMs = options.HeartbeatIntervalMs;

        if (options.MaxPollIntervalMs is > 0)
            config.MaxPollIntervalMs = options.MaxPollIntervalMs;

        if (options.MaxPartitionFetchBytes is > 0)
            config.MaxPartitionFetchBytes = options.MaxPartitionFetchBytes;

        if (options.FetchMaxBytes is > 0)
            config.FetchMaxBytes = options.FetchMaxBytes;

        if (options.QueuedMinMessages is > 0)
            config.QueuedMinMessages = options.QueuedMinMessages;

        if (options.QueuedMaxMessagesKbytes is > 0)
            config.QueuedMaxMessagesKbytes = options.QueuedMaxMessagesKbytes;

        if (options.FetchQueueBackoffMs is >= 0)
            config.FetchQueueBackoffMs = options.FetchQueueBackoffMs;
    }

    private static string NormalizeBootstrapServers(string bootstrapServers)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(bootstrapServers);

        var normalizedEndpoints = bootstrapServers
            .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            .Select(NormalizeBootstrapEndpoint)
            .ToArray();

        return string.Join(',', normalizedEndpoints);
    }

    private static string NormalizeBootstrapEndpoint(string endpoint)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpoint);

        var trimmedEndpoint = endpoint.Trim().TrimEnd('/');

        if (!trimmedEndpoint.Contains("://", StringComparison.Ordinal))
            return trimmedEndpoint;

        if (!Uri.TryCreate(trimmedEndpoint, UriKind.Absolute, out var endpointUri)
            || string.IsNullOrWhiteSpace(endpointUri.Host)
            || endpointUri.Port <= 0)
        {
            return trimmedEndpoint;
        }

        return $"{endpointUri.Host}:{endpointUri.Port}";
    }
}
