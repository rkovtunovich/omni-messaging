using Infrastructure.Messaging.Idempotency.Abstractions;
using Infrastructure.Messaging.Kafka.Configuration.Settings;

namespace Infrastructure.Messaging.Kafka;

/// <summary>
/// Validates Kafka topology configuration against injected contract and transport manifests.
/// </summary>
public interface IKafkaTopologyValidator
{
    void Validate(KafkaSettings settings, IdempotencyOptions idempotencyOptions, bool strictTopology);
}

/// <summary>
/// Default topology validator that checks neutral contracts and Kafka-owned bindings.
/// </summary>
public sealed class KafkaTopologyValidator(
    ILogger<KafkaTopologyValidator> logger,
    IEventSchemaCatalog schemaCatalog,
    IEventRouteCatalog routeCatalog,
    IEventSecurityPolicyCatalog securityPolicyCatalog,
    IEventConsumerPolicyCatalog consumerPolicyCatalog,
    IKafkaTransportManifest transportManifest,
    IKafkaRecoveryManifest recoveryManifest) : IKafkaTopologyValidator
{
    private const string KafkaValidationTopicMode = "KafkaValidationTopic";

    public void Validate(KafkaSettings settings, IdempotencyOptions idempotencyOptions, bool strictTopology)
    {
        ArgumentNullException.ThrowIfNull(settings);
        ArgumentNullException.ThrowIfNull(idempotencyOptions);

        var errors = new List<TopologyError>();

        ValidateRecoveryTopology(errors);
        ValidateRecoverySecurity(errors);
        ValidateProducers(settings.Producers, errors);
        ValidateConsumers(settings.Consumers, idempotencyOptions, errors);

        if (errors.Count is 0)
        {
            logger.LogInformation(
                "Kafka topology validated for {ProducerCount} producers and {ConsumerCount} consumers.",
                settings.Producers.Count,
                settings.Consumers.Count);
            return;
        }

        foreach (var error in errors)
        {
            logger.LogWarning(
                "Kafka topology validation failed for {Owner} with schemaId {SchemaId}: {Detail}",
                error.Owner,
                error.SchemaId ?? "<none>",
                FormatError(error));
        }

        var aggregatedErrors = string.Join("; ", errors.Select(FormatError));
        var message = $"Kafka topology validation failed: {aggregatedErrors}";

        if (strictTopology)
            throw new InvalidOperationException(message);

        logger.LogWarning(
            "Kafka topology validation completed with {ErrorCount} errors: {Errors}",
            errors.Count,
            aggregatedErrors);
    }

    private void ValidateProducers(
        IReadOnlyCollection<ProducerSettings> producers,
        ICollection<TopologyError> errors)
    {
        foreach (var producer in producers)
        {
            var ownerName = string.IsNullOrWhiteSpace(producer.Name)
                ? producer.SchemaId ?? "<unknown>"
                : producer.Name;
            var owner = $"Producer '{ownerName}'";

            if (string.IsNullOrWhiteSpace(producer.SchemaId))
            {
                errors.Add(new TopologyError(owner, null, "MissingSchemaId", null));
                continue;
            }

            ValidateSchemaBindings(owner, producer.SchemaId, errors);
        }
    }

    private void ValidateConsumers(
        IReadOnlyCollection<ConsumerSettings> consumers,
        IdempotencyOptions idempotencyDefaults,
        ICollection<TopologyError> errors)
    {
        foreach (var consumer in consumers)
        {
            var owner = $"Consumer '{consumer.Name}'";
            var idempotencyOptions = consumer.ResolveIdempotencyOptions(idempotencyDefaults);
            var hasGroupId = !string.IsNullOrWhiteSpace(consumer.GroupId);
            var hasSchemas = consumer.SchemaIds is { Count: > 0 };

            if (!hasGroupId)
                errors.Add(new TopologyError(owner, null, "MissingGroupId", null));

            if (!hasSchemas)
                errors.Add(new TopologyError(owner, null, "MissingSchemaId", null));

            if (!hasGroupId || !hasSchemas)
                continue;

            foreach (var schemaId in consumer.SchemaIds!.Distinct(StringComparer.OrdinalIgnoreCase))
            {
                var binding = ValidateSchemaBindings(owner, schemaId, errors);
                if (binding is null)
                    continue;

                if (binding.ConsumerPolicy.RequiresIdempotency && !idempotencyOptions.Enabled)
                    errors.Add(new TopologyError(owner, binding.Topic.Topic, "IdempotencyRequired", schemaId));
            }
        }
    }

    private ResolvedBinding? ValidateSchemaBindings(
        string owner,
        string schemaId,
        ICollection<TopologyError> errors)
    {
        if (!schemaCatalog.TryGet(schemaId, out _))
        {
            errors.Add(new TopologyError(owner, null, "UnknownSchema", schemaId));
            return null;
        }

        if (!routeCatalog.TryGetRouteForSchema(schemaId, out var route))
        {
            errors.Add(new TopologyError(owner, null, "SchemaNotMapped", schemaId));
            return null;
        }

        if (!transportManifest.SchemaDestinations.TryGetValue(schemaId, out var topic))
        {
            errors.Add(new TopologyError(owner, null, "MissingTransportBinding", schemaId));
            return null;
        }

        if (!transportManifest.Topics.TryGetValue(topic, out var topicDescriptor))
        {
            errors.Add(new TopologyError(owner, topic, "UnknownTopic", schemaId));
            return null;
        }

        if (!consumerPolicyCatalog.TryGet(route, out var consumerPolicy))
        {
            errors.Add(new TopologyError(owner, topic, "MissingConsumerPolicy", schemaId));
            return null;
        }

        return new ResolvedBinding(topicDescriptor, consumerPolicy);
    }

    private void ValidateRecoverySecurity(ICollection<TopologyError> errors)
    {
        foreach (var (schemaId, topic) in transportManifest.SchemaDestinations)
        {
            var owner = $"Kafka binding '{schemaId}'";

            if (!schemaCatalog.TryGet(schemaId, out _))
            {
                errors.Add(new TopologyError(owner, topic, "UnknownSchema", schemaId));
                continue;
            }

            if (!routeCatalog.TryGetRouteForSchema(schemaId, out var route))
            {
                errors.Add(new TopologyError(owner, topic, "SchemaNotMapped", schemaId));
                continue;
            }

            if (!securityPolicyCatalog.TryGet(route, out var securityPolicy))
            {
                errors.Add(new TopologyError(owner, topic, "MissingSecurityPolicy", schemaId));
                continue;
            }

            if (!recoveryManifest.Topics.TryGetValue(topic, out var recoveryPolicy))
            {
                errors.Add(new TopologyError(owner, topic, "MissingRecoveryPolicy", schemaId));
                continue;
            }

            if (securityPolicy.IsSensitive && !recoveryPolicy.IsSensitive)
                errors.Add(new TopologyError(owner, topic, "RecoverySensitivityMismatch", schemaId));
        }
    }

    private void ValidateRecoveryTopology(ICollection<TopologyError> errors)
    {
        foreach (var (topic, recoveryPolicy) in recoveryManifest.Topics)
        {
            var owner = $"Kafka recovery policy '{topic}'";

            if (!ContainsPhysicalTopic(recoveryPolicy.DeadLetterTopic))
                errors.Add(new TopologyError(
                    owner,
                    recoveryPolicy.DeadLetterTopic,
                    "UnknownDeadLetterTopic",
                    null));

            var validationRoute = recoveryPolicy.Recovery.ValidationRoute;
            if (validationRoute is { Mode: KafkaValidationTopicMode }
                && !ContainsPhysicalTopic(validationRoute.Destination))
                errors.Add(new TopologyError(
                    owner,
                    validationRoute.Destination,
                    "UnknownValidationTopic",
                    null));
        }
    }

    private bool ContainsPhysicalTopic(string topic) =>
        !string.IsNullOrWhiteSpace(topic)
        && transportManifest.Topics.Keys.Contains(topic, StringComparer.Ordinal);

    private static string FormatError(TopologyError error) =>
        error.Reason switch
        {
            "MissingSchemaId" =>
                $"{error.Owner} is missing a schemaId for routing and validation.",
            "MissingGroupId" =>
                $"{error.Owner} must configure a consumer GroupId.",
            "UnknownSchema" =>
                $"{error.Owner} references unknown schemaId '{error.SchemaId}'.",
            "SchemaNotMapped" =>
                $"{error.Owner} references schemaId '{error.SchemaId}' that has no logical route.",
            "MissingTransportBinding" =>
                $"{error.Owner} references schemaId '{error.SchemaId}' that has no Kafka transport binding.",
            "UnknownTopic" =>
                $"{error.Owner} resolved to unknown Kafka topic '{error.Topic}' from schemaId '{error.SchemaId}'.",
            "MissingConsumerPolicy" =>
                $"{error.Owner} has no consumer policy for schemaId '{error.SchemaId}'.",
            "MissingSecurityPolicy" =>
                $"{error.Owner} has no security policy for schemaId '{error.SchemaId}'.",
            "MissingRecoveryPolicy" =>
                $"{error.Owner} resolved to Kafka topic '{error.Topic}' without a recovery policy.",
            "UnknownDeadLetterTopic" =>
                $"{error.Owner} references unknown dead-letter Kafka topic '{error.Topic}'.",
            "UnknownValidationTopic" =>
                $"{error.Owner} references unknown Kafka validation topic '{error.Topic}'.",
            "RecoverySensitivityMismatch" =>
                $"{error.Owner} resolves sensitive schemaId '{error.SchemaId}' to Kafka topic '{error.Topic}' whose recovery policy is not sensitive.",
            "IdempotencyRequired" =>
                $"{error.Owner} requires consumer idempotency for topic '{error.Topic}' but idempotency is disabled.",
            _ =>
                $"{error.Owner} validation failed for schemaId '{error.SchemaId ?? "<unknown>"}'."
        };

    private sealed record ResolvedBinding(
        KafkaTopicBindingDescriptor Topic,
        EventConsumerPolicyDescriptor ConsumerPolicy);

    private sealed record TopologyError(
        string Owner,
        string? Topic,
        string Reason,
        string? SchemaId);
}
