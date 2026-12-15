namespace OmniResourceSuite.Messaging.CodeGen;

internal static class TopicSchemaCollector
{
    public static IReadOnlyDictionary<string, IReadOnlyCollection<MessagePlan>> Collect(
        ContextPlan context,
        ISet<string>? availableTypeNames = null)
    {
        var messagesByName = context.Messages
            .Where(message => !string.IsNullOrWhiteSpace(message.SchemaId))
            .Where(message => availableTypeNames is null || availableTypeNames.Contains(message.TypeName))
            .ToDictionary(message => message.Name, StringComparer.Ordinal);

        var messagesBySchema = messagesByName.Values.ToDictionary(message => message.TypeName, StringComparer.Ordinal);

        var topicSchemas = new Dictionary<string, IReadOnlyCollection<MessagePlan>>(StringComparer.Ordinal);

        foreach (var topic in context.TopicMessages.OrderBy(topic => topic.Key, StringComparer.Ordinal))
        {
            var schemas = CollectMappedSchemas(context, topic.Key, messagesBySchema, availableTypeNames);
            if (schemas.Count == 0)
            {
                schemas = topic.Value
                    .Select(messageName => messagesByName.GetValueOrDefault(messageName))
                    .Where(message => message is not null)
                    .Select(message => message!)
                    .GroupBy(message => message.SchemaId, StringComparer.Ordinal)
                    .Select(group => group.First())
                    .OrderBy(message => message.SchemaId, StringComparer.Ordinal)
                    .ToList();
            }

            if (schemas.Count == 0) continue;

            topicSchemas[topic.Key] = schemas;
        }

        return topicSchemas;
    }

    private static List<MessagePlan> CollectMappedSchemas(
        ContextPlan context,
        string topicName,
        IReadOnlyDictionary<string, MessagePlan> messagesBySchema,
        ISet<string>? availableTypeNames)
    {
        if (messagesBySchema.Count == 0) return [];

        var mappings = context.TopicMappings.Values
            .Where(mapping => string.Equals(mapping.TopicName, topicName, StringComparison.Ordinal))
            .OrderBy(mapping => mapping.ChannelName, StringComparer.Ordinal)
            .ToArray();

        if (mappings is [])
            return [];

        var mapped = new Dictionary<string, MessagePlan>(StringComparer.Ordinal);

        foreach (var mapping in mappings)
        {
            if (!context.ChannelContentTypes.TryGetValue(mapping.ChannelName, out var contentTypePlan))
                throw new InvalidOperationException(
                    $"Logical route '{mapping.ChannelName}' does not have generated content-type policy.");

            foreach (var pair in mapping.SchemaMappings.OrderBy(pair => pair.Key, StringComparer.Ordinal))
            {
                var typeName = pair.Value;
                var defaultContentType = contentTypePlan.DefaultContentType;
                var supportedContentTypes = contentTypePlan.AllowedContentTypes;
                var schemaVersion = 1;
                if (messagesBySchema.TryGetValue(pair.Value, out var messagePlan))
                {
                    typeName = messagePlan.TypeName;
                    defaultContentType = messagePlan.DefaultContentType;
                    supportedContentTypes = messagePlan.SupportedContentTypes;
                    schemaVersion = messagePlan.SchemaVersion;
                }

                if (availableTypeNames is not null && !availableTypeNames.Contains(typeName))
                    continue;

                var candidate = new MessagePlan(
                    pair.Value,
                    pair.Key,
                    typeName,
                    defaultContentType,
                    supportedContentTypes,
                    schemaVersion);

                if (mapped.TryGetValue(pair.Key, out var existing)
                    && !string.Equals(existing.TypeName, candidate.TypeName, StringComparison.Ordinal))
                    throw new InvalidOperationException(
                        $"Kafka topic '{topicName}' maps schema '{pair.Key}' to both '{existing.TypeName}' and '{candidate.TypeName}'.");

                mapped[pair.Key] = candidate;
            }
        }

        return [.. mapped.Values.OrderBy(message => message.SchemaId, StringComparer.Ordinal)];
    }
}
