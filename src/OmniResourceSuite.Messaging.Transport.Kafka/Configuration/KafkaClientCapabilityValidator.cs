namespace Infrastructure.Messaging.Kafka.Configuration;

/// <summary>
/// Validates the supported Omni Kafka client capability surface before clients are built.
/// </summary>
public static class KafkaClientCapabilityValidator
{
    public static void Validate(KafkaSettings settings)
    {
        ArgumentNullException.ThrowIfNull(settings);

        var errors = new List<string>();

        ValidateProducerDefaults(settings.ProducerDefaults, errors);
        ValidateConsumerDefaults(settings.ConsumerDefaults, errors);

        foreach (var producer in settings.Producers)
            ValidateProducer(producer, errors);

        foreach (var consumer in settings.Consumers)
            ValidateConsumer(consumer, settings.ConsumerDefaults, errors);

        if (errors.Count is 0)
            return;

        throw new InvalidOperationException(
            $"Kafka client capability configuration is invalid: {string.Join("; ", errors)}");
    }

    public static void ValidateConsumer(ConsumerSettings consumer, ConsumerDefaults defaults)
    {
        ArgumentNullException.ThrowIfNull(consumer);
        ArgumentNullException.ThrowIfNull(defaults);

        var errors = new List<string>();
        ValidateConsumerDefaults(defaults, errors);
        ValidateConsumer(consumer, defaults, errors);

        if (errors.Count is 0)
            return;

        throw new InvalidOperationException(
            $"Kafka consumer '{ResolveName(consumer)}' capability configuration is invalid: {string.Join("; ", errors)}");
    }

    private static void ValidateConsumer(
        ConsumerSettings consumer,
        ConsumerDefaults defaults,
        List<string> errors)
    {
        var name = ResolveName(consumer);
        var options = consumer.ResolveClientOptions(defaults);

        if (options.EnableAutoCommit && !options.EnableAutoOffsetStore)
        {
            errors.Add(
                $"Consumer '{name}' enables auto commit but disables auto offset store; set EnableAutoOffsetStore=true or keep the Omni manual explicit-commit profile.");
        }

        if (options.GroupProtocol is GroupProtocol.Consumer)
        {
            AddConsumerProtocolErrorIfConfigured(
                consumer,
                defaults.SessionTimeoutMs,
                nameof(ConsumerSettings.SessionTimeoutMs),
                errors,
                name);
            AddConsumerProtocolErrorIfConfigured(
                consumer,
                defaults.HeartbeatIntervalMs,
                nameof(ConsumerSettings.HeartbeatIntervalMs),
                errors,
                name);
            AddConsumerProtocolErrorIfConfigured(
                consumer,
                defaults.PartitionAssignmentStrategy,
                nameof(ConsumerSettings.PartitionAssignmentStrategy),
                errors,
                name);
        }
        else if (!string.IsNullOrWhiteSpace(options.GroupRemoteAssignor))
        {
            errors.Add(
                $"Consumer '{name}' configures GroupRemoteAssignor, which is supported only when GroupProtocol=Consumer.");
        }

        if (consumer.MaxPollRecords is not null)
        {
            errors.Add(
                $"Consumer '{name}' configures MaxPollRecords, which is not a supported Confluent.Kafka .NET setting in Omni.");
        }

        AddPositiveConsumerErrorIfInvalid(consumer.SessionTimeoutMs, nameof(ConsumerSettings.SessionTimeoutMs), name, errors);
        AddPositiveConsumerErrorIfInvalid(consumer.HeartbeatIntervalMs, nameof(ConsumerSettings.HeartbeatIntervalMs), name, errors);
        AddPositiveConsumerErrorIfInvalid(consumer.MaxPollIntervalMs, nameof(ConsumerSettings.MaxPollIntervalMs), name, errors);
        AddPositiveConsumerErrorIfInvalid(consumer.MaxPartitionFetchBytes, nameof(ConsumerSettings.MaxPartitionFetchBytes), name, errors);
        AddPositiveConsumerErrorIfInvalid(consumer.FetchMaxBytes, nameof(ConsumerSettings.FetchMaxBytes), name, errors);
        AddPositiveConsumerErrorIfInvalid(consumer.QueuedMinMessages, nameof(ConsumerSettings.QueuedMinMessages), name, errors);
        AddPositiveConsumerErrorIfInvalid(consumer.QueuedMaxMessagesKbytes, nameof(ConsumerSettings.QueuedMaxMessagesKbytes), name, errors);
        AddNonNegativeConsumerErrorIfInvalid(consumer.FetchQueueBackoffMs, nameof(ConsumerSettings.FetchQueueBackoffMs), name, errors);
    }

    private static void ValidateProducerDefaults(ProducerDefaults defaults, List<string> errors)
    {
        AddProducerNonNegativeErrorIfInvalid(defaults.LingerMs, "ProducerDefaults.LingerMs", errors);
        AddProducerErrorIfInvalid(defaults.BatchSize, "ProducerDefaults.BatchSize", errors);
        AddProducerErrorIfInvalid(defaults.QueueBufferingMaxMessages, "ProducerDefaults.QueueBufferingMaxMessages", errors);
        AddProducerErrorIfInvalid(defaults.QueueBufferingMaxKbytes, "ProducerDefaults.QueueBufferingMaxKbytes", errors);
        AddProducerErrorIfInvalid(defaults.MessageTimeoutMs, "ProducerDefaults.MessageTimeoutMs", errors);
        AddProducerErrorIfInvalid(defaults.MessageSendMaxRetries, "ProducerDefaults.MessageSendMaxRetries", errors);
        AddProducerErrorIfInvalid(defaults.RetryBackoffMs, "ProducerDefaults.RetryBackoffMs", errors);
        AddProducerErrorIfInvalid(defaults.MaxInFlight, "ProducerDefaults.MaxInFlight", errors);

        if (defaults.MaxInFlight is > 5)
        {
            errors.Add(
                "ProducerDefaults.MaxInFlight must be 5 or lower because Omni keeps idempotent producers enabled.");
        }

        if (!string.IsNullOrWhiteSpace(defaults.TransactionalId))
        {
            errors.Add(
                "ProducerDefaults.TransactionalId is deferred; Omni does not expose Kafka transactional producers through the shared publisher.");
        }

        if (defaults.MaxBlockMs is not null)
        {
            errors.Add(
                "ProducerDefaults.MaxBlockMs is not supported by Confluent.Kafka .NET; use bounded producer queues and delivery timeouts instead.");
        }
    }

    private static void ValidateConsumerDefaults(ConsumerDefaults defaults, List<string> errors)
    {
        if (defaults.EnableAutoCommit && !defaults.EnableAutoOffsetStore)
        {
            errors.Add(
                "ConsumerDefaults enables auto commit but disables auto offset store; set EnableAutoOffsetStore=true or keep the Omni manual explicit-commit profile.");
        }

        if (defaults.GroupProtocol is GroupProtocol.Consumer)
        {
            AddConsumerDefaultProtocolErrorIfConfigured(defaults.SessionTimeoutMs, nameof(ConsumerDefaults.SessionTimeoutMs), errors);
            AddConsumerDefaultProtocolErrorIfConfigured(defaults.HeartbeatIntervalMs, nameof(ConsumerDefaults.HeartbeatIntervalMs), errors);
            AddConsumerDefaultProtocolErrorIfConfigured(defaults.PartitionAssignmentStrategy, nameof(ConsumerDefaults.PartitionAssignmentStrategy), errors);
        }
        else if (!string.IsNullOrWhiteSpace(defaults.GroupRemoteAssignor))
        {
            errors.Add(
                "ConsumerDefaults.GroupRemoteAssignor is supported only when ConsumerDefaults.GroupProtocol=Consumer.");
        }

        AddConsumerDefaultErrorIfInvalid(defaults.SessionTimeoutMs, nameof(ConsumerDefaults.SessionTimeoutMs), errors);
        AddConsumerDefaultErrorIfInvalid(defaults.HeartbeatIntervalMs, nameof(ConsumerDefaults.HeartbeatIntervalMs), errors);
        AddConsumerDefaultErrorIfInvalid(defaults.MaxPollIntervalMs, nameof(ConsumerDefaults.MaxPollIntervalMs), errors);
        AddConsumerDefaultErrorIfInvalid(defaults.MaxPartitionFetchBytes, nameof(ConsumerDefaults.MaxPartitionFetchBytes), errors);
        AddConsumerDefaultErrorIfInvalid(defaults.FetchMaxBytes, nameof(ConsumerDefaults.FetchMaxBytes), errors);
        AddConsumerDefaultErrorIfInvalid(defaults.QueuedMinMessages, nameof(ConsumerDefaults.QueuedMinMessages), errors);
        AddConsumerDefaultErrorIfInvalid(defaults.QueuedMaxMessagesKbytes, nameof(ConsumerDefaults.QueuedMaxMessagesKbytes), errors);
        AddConsumerDefaultNonNegativeErrorIfInvalid(defaults.FetchQueueBackoffMs, nameof(ConsumerDefaults.FetchQueueBackoffMs), errors);
    }

    private static void ValidateProducer(ProducerSettings producer, List<string> errors)
    {
        var name = string.IsNullOrWhiteSpace(producer.Name)
            ? producer.SchemaId ?? "<unknown>"
            : producer.Name;

        AddProducerNonNegativeErrorIfInvalid(producer.LingerMs, $"Producer '{name}' LingerMs", errors);
        AddProducerErrorIfInvalid(producer.BatchSize, $"Producer '{name}' BatchSize", errors);
        AddProducerErrorIfInvalid(producer.QueueBufferingMaxMessages, $"Producer '{name}' QueueBufferingMaxMessages", errors);
        AddProducerErrorIfInvalid(producer.QueueBufferingMaxKbytes, $"Producer '{name}' QueueBufferingMaxKbytes", errors);
        AddProducerErrorIfInvalid(producer.MessageTimeoutMs, $"Producer '{name}' MessageTimeoutMs", errors);
        AddProducerErrorIfInvalid(producer.MessageSendMaxRetries, $"Producer '{name}' MessageSendMaxRetries", errors);
        AddProducerErrorIfInvalid(producer.RetryBackoffMs, $"Producer '{name}' RetryBackoffMs", errors);
        AddProducerErrorIfInvalid(producer.MaxInFlight, $"Producer '{name}' MaxInFlight", errors);

        if (producer.MaxInFlight is > 5)
        {
            errors.Add(
                $"Producer '{name}' MaxInFlight must be 5 or lower because Omni keeps idempotent producers enabled.");
        }

        if (!string.IsNullOrWhiteSpace(producer.TransactionalId))
        {
            errors.Add(
                $"Producer '{name}' configures TransactionalId, but Omni does not expose Kafka transactional producers through the shared publisher.");
        }

        if (producer.MaxBlockMs is not null)
        {
            errors.Add(
                $"Producer '{name}' configures MaxBlockMs, which is not supported by Confluent.Kafka .NET; use bounded producer queues and delivery timeouts instead.");
        }
    }

    private static void AddConsumerProtocolErrorIfConfigured<T>(
        ConsumerSettings consumer,
        T? defaultValue,
        string settingName,
        List<string> errors,
        string consumerName)
    {
        var property = typeof(ConsumerSettings).GetProperty(settingName)
            ?? throw new InvalidOperationException($"Consumer setting '{settingName}' was not found.");
        var configuredValue = property.GetValue(consumer);

        if (configuredValue is null && defaultValue is null)
            return;

        errors.Add(
            $"Consumer '{consumerName}' uses GroupProtocol=Consumer, so {settingName} is broker-managed or replaced by GroupRemoteAssignor and must not be configured.");
    }

    private static void AddPositiveConsumerErrorIfInvalid(
        int? value,
        string settingName,
        string consumerName,
        List<string> errors)
    {
        if (value is null or > 0)
            return;

        errors.Add($"Consumer '{consumerName}' {settingName} must be greater than zero when configured.");
    }

    private static void AddNonNegativeConsumerErrorIfInvalid(
        int? value,
        string settingName,
        string consumerName,
        List<string> errors)
    {
        if (value is null or >= 0)
            return;

        errors.Add($"Consumer '{consumerName}' {settingName} must be zero or greater when configured.");
    }

    private static void AddConsumerDefaultProtocolErrorIfConfigured<T>(
        T? value,
        string settingName,
        List<string> errors)
    {
        if (value is null)
            return;

        errors.Add(
            $"ConsumerDefaults uses GroupProtocol=Consumer, so {settingName} is broker-managed or replaced by GroupRemoteAssignor and must not be configured.");
    }

    private static void AddConsumerDefaultErrorIfInvalid(int? value, string settingName, List<string> errors)
    {
        if (value is null or > 0)
            return;

        errors.Add($"ConsumerDefaults.{settingName} must be greater than zero when configured.");
    }

    private static void AddConsumerDefaultNonNegativeErrorIfInvalid(int? value, string settingName, List<string> errors)
    {
        if (value is null or >= 0)
            return;

        errors.Add($"ConsumerDefaults.{settingName} must be zero or greater when configured.");
    }

    private static void AddProducerErrorIfInvalid(int? value, string settingName, List<string> errors)
    {
        if (value is null or > 0)
            return;

        errors.Add($"{settingName} must be greater than zero when configured.");
    }

    private static void AddProducerNonNegativeErrorIfInvalid(int? value, string settingName, List<string> errors)
    {
        if (value is null or >= 0)
            return;

        errors.Add($"{settingName} must be zero or greater when configured.");
    }

    private static string ResolveName(ConsumerSettings consumer)
    {
        return string.IsNullOrWhiteSpace(consumer.Name)
            ? consumer.GroupId ?? "<unknown>"
            : consumer.Name;
    }
}
