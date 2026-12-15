namespace OmniResourceSuite.Messaging.CodeGen;

internal static class RecoveryValidationRouteContractValidator
{
    private const string KafkaValidationTopicMode = "KafkaValidationTopic";

    public static void Validate(
        RecoveryContract recovery,
        IReadOnlyCollection<ContextPlan> contexts)
    {
        var schemasByTopic = CollectSchemasByTopic(contexts);

        foreach (var (sourceTopic, policy) in recovery.Topics)
        {
            var route = policy.ValidationRoute;
            if (route is null || route.Mode is not KafkaValidationTopicMode)
                continue;

            if (string.IsNullOrWhiteSpace(route.ProducerIdentity))
                throw new InvalidOperationException(
                    $"Recovery topic '{sourceTopic}' Kafka validation route must declare a dedicated producer identity.");

            if (!schemasByTopic.TryGetValue(route.Destination, out var resolvableSchemaIds))
                throw new InvalidOperationException(
                    $"Recovery topic '{sourceTopic}' validation destination '{route.Destination}' has no generated schema registry.");

            string[] unresolvableSchemaIds =
            [
                .. route.AcceptedSchemaIds
                    .Where(schemaId => !resolvableSchemaIds.Contains(schemaId))
                    .OrderBy(schemaId => schemaId, StringComparer.Ordinal)
            ];

            if (unresolvableSchemaIds is [])
                continue;

            throw new InvalidOperationException(
                $"Recovery topic '{sourceTopic}' validation route accepts schemas that destination '{route.Destination}' cannot resolve: {string.Join(", ", unresolvableSchemaIds)}.");
        }
    }

    private static IReadOnlyDictionary<string, HashSet<string>> CollectSchemasByTopic(
        IReadOnlyCollection<ContextPlan> contexts)
    {
        var schemasByTopic = new Dictionary<string, HashSet<string>>(StringComparer.Ordinal);

        foreach (var context in contexts)
        {
            var availableTypes = context.Schemas
                .Select(schema => schema.Name)
                .ToHashSet(StringComparer.Ordinal);
            var topicSchemas = TopicSchemaCollector.Collect(context, availableTypes);

            foreach (var (topic, messages) in topicSchemas)
            {
                var schemaIds = messages
                    .Select(message => message.SchemaId)
                    .OfType<string>()
                    .ToHashSet(StringComparer.Ordinal);

                if (schemasByTopic.TryGetValue(topic, out var existing))
                {
                    existing.UnionWith(schemaIds);
                    continue;
                }

                schemasByTopic[topic] = schemaIds;
            }
        }

        return schemasByTopic;
    }
}
