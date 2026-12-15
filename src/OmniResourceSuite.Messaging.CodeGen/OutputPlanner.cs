using System.Text.Json.Nodes;

namespace OmniResourceSuite.Messaging.CodeGen;

public sealed class OutputPlanner(GeneratorOptions options)
{
    private readonly GeneratorOptions _options = options ?? throw new ArgumentNullException(nameof(options));

    public GenerationPlan Build(AsyncApiDocumentModel document)
    {
        ArgumentNullException.ThrowIfNull(document);
        IdempotencyKeyContractValidator.Validate(document);
        if (_options.IncludesProfile(GenerationProfileNames.Kafka))
            ValidateSharedTopicTopology(document.Channels.Values);

        var messageContexts = BuildMessageContexts(document);
        var usedMessages = _options.IncludesProfile(GenerationProfileNames.Kafka)
            ? document.Messages.Values
                .Where(message => messageContexts.ContainsKey(message.Name))
                .ToList()
            : document.Messages.Values.ToList();
        var contextBuilders = new Dictionary<string, ContextPlanBuilder>(StringComparer.Ordinal);

        foreach (var channel in document.Channels.Values.OrderBy(channel => channel.Name, StringComparer.Ordinal))
        {
            if (channel.IsRecoveryValidationRoute && !_options.IncludesProfile(GenerationProfileNames.Kafka))
                continue;

            var contextName = ResolveContext(channel);
            var builder = GetBuilder(contextBuilders, contextName);
            var defaultContentType = ResolveDefaultContentType(channel, document);
            var allowedContentTypes = ResolveAllowedContentTypes(channel, document);
            builder.AddChannelContentTypePlan(channel.Name, defaultContentType, allowedContentTypes);

            if (_options.IncludesProfile(GenerationProfileNames.Kafka))
            {
                builder.Topics.Add(channel.TopicName);
                builder.AddTopicMessages(channel.TopicName, channel.MessageReferences);
                builder.AddTopicPlan(
                    channel.TopicName,
                    defaultContentType,
                    allowedContentTypes,
                    channel.IsSensitive,
                    channel.ConsumerIdempotency == ConsumerIdempotencyRequirement.Required,
                    string.IsNullOrWhiteSpace(channel.IdempotencyKey) ? null : channel.IdempotencyKey.Trim(),
                    channel.PartitionKeyPolicy,
                    channel.Partitions,
                    channel.Replicas,
                    channel.TopicConfiguration,
                    document.Recovery.Topics[channel.TopicName]);

                if (document.TopicMappings.TryGetValue(channel.Name, out var topicMapping))
                    builder.AddTopicMapping(topicMapping);
            }

            foreach (var messageReference in channel.MessageReferences)
                builder.MessageNames.Add(messageReference);
        }

        foreach (var message in usedMessages)
        {
            var messageContext = DetermineMessageContext(message, messageContexts);
            var builder = GetBuilder(contextBuilders, messageContext);
            var typeName = string.IsNullOrWhiteSpace(message.PayloadSchemaName) ? message.Name : message.PayloadSchemaName!;
            var defaultContentType = ResolveMessageContentType(message, document.DefaultContentType);
            var supportedContentTypes = ResolveSupportedContentTypes(message, document.DefaultContentType);
            var schemaVersion = ResolveSchemaVersion(message, document.Schemas);
            builder.AddMessage(new MessagePlan(message.Name, message.SchemaId, typeName, defaultContentType, supportedContentTypes, schemaVersion));
        }

        foreach (var schema in document.Schemas.Values.OrderBy(schema => schema.Name, StringComparer.Ordinal))
        {
            if (schema.BoundedContext is null && !IsPayloadSchema(schema, usedMessages))
            {
                continue;
            }

            var schemaContext = DetermineSchemaContext(schema, document, messageContexts, usedMessages);
            var builder = GetBuilder(contextBuilders, schemaContext);

            builder.AddSchema(
                schema,
                dependency => CollectDependencies(dependency, document.Schemas),
                dependency => ResolveSchema(dependency, document.Schemas),
                dependency => string.IsNullOrWhiteSpace(dependency.BoundedContext)
                    ? builder
                    : GetBuilder(contextBuilders, DetermineSchemaContext(dependency, document, messageContexts, usedMessages)),
                isPrimary: true);
        }

        foreach (var message in usedMessages.Where(message => !string.IsNullOrWhiteSpace(message.PayloadSchemaName)))
        {
            var payloadName = message.PayloadSchemaName!;
            if (!document.Schemas.TryGetValue(payloadName, out var payloadSchema)) continue;

            var schemaContext = DetermineSchemaContext(payloadSchema, document, messageContexts, usedMessages);
            var builder = GetBuilder(contextBuilders, schemaContext);

            var schemaObject = payloadSchema.Schema.DeepClone().AsObject();
            schemaObject["title"] = message.Name;

            var syntheticSchema = new AsyncApiSchema(message.Name, schemaObject, payloadSchema.BoundedContext, payloadSchema.FieldIds);

            builder.AddSchema(
                syntheticSchema,
                dependency => CollectDependencies(dependency, document.Schemas),
                dependency => ResolveSchema(dependency, document.Schemas),
                dependency => string.IsNullOrWhiteSpace(dependency.BoundedContext)
                    ? builder
                    : GetBuilder(contextBuilders, DetermineSchemaContext(dependency, document, messageContexts, usedMessages)),
                isPrimary: true);
        }

        var contexts = contextBuilders.Values
            .OrderBy(builder => builder.ContextName, StringComparer.Ordinal)
            .Select(builder => builder.Build())
            .ToList();

        if (_options.IncludesProfile(GenerationProfileNames.Kafka))
            RecoveryValidationRouteContractValidator.Validate(document.Recovery, contexts);

        var schemaToTopicMap = _options.IncludesProfile(GenerationProfileNames.Kafka)
            ? BuildSchemaToTopicMap(contexts, document.Recovery)
            : new Dictionary<string, string>(StringComparer.Ordinal);
        var eventRoutes = BuildEventRoutes(document);
        var protobufContracts = ProtobufContractPlanner.Build(document, contexts);

        return new GenerationPlan(
            _options.RootNamespace,
            _options.PackageName,
            _options.CatalogModuleName,
            _options.CatalogRegistrationMethodName,
            document.DefaultContentType,
            document.HeaderNames,
            schemaToTopicMap,
            eventRoutes,
            contexts,
            protobufContracts,
            document.Recovery);
    }

    private IReadOnlyCollection<EventRoutePlan> BuildEventRoutes(AsyncApiDocumentModel document)
    {
        List<EventRoutePlan> routes = [];
        var routesBySchema = new Dictionary<string, string>(StringComparer.Ordinal);
        var validationDestinations = document.Recovery.Topics.Values
            .Select(policy => policy.ValidationRoute)
            .OfType<RecoveryValidationRoute>()
            .Where(route => string.Equals(
                route.Mode,
                "KafkaValidationTopic",
                StringComparison.Ordinal))
            .Select(route => route.Destination)
            .ToHashSet(StringComparer.Ordinal);

        foreach (var channel in document.Channels.Values.OrderBy(channel => channel.Name, StringComparer.Ordinal))
        {
            if (channel.IsRecoveryValidationRoute || validationDestinations.Contains(channel.TopicName))
                continue;

            var schemaIds = ResolveChannelSchemaIds(channel, document);
            if (schemaIds is [])
                continue;

            foreach (var schemaId in schemaIds)
                AddSchemaRouteMapping(routesBySchema, schemaId, channel.Name);

            routes.Add(new EventRoutePlan(
                channel.Name,
                _options.IncludesProfile(GenerationProfileNames.Kafka) ? channel.TopicName : channel.Name,
                ResolveDefaultContentType(channel, document),
                ResolveAllowedContentTypes(channel, document),
                channel.IsSensitive,
                channel.ConsumerIdempotency == ConsumerIdempotencyRequirement.Required,
                string.IsNullOrWhiteSpace(channel.IdempotencyKey) ? null : channel.IdempotencyKey.Trim(),
                channel.PartitionKeyPolicy,
                schemaIds));
        }

        return routes;
    }

    private static string[] ResolveChannelSchemaIds(
        AsyncApiChannel channel,
        AsyncApiDocumentModel document)
    {
        var schemaIds = new HashSet<string>(StringComparer.Ordinal);

        foreach (var messageReference in channel.MessageReferences)
            if (document.Messages.TryGetValue(messageReference, out var message)
                && !string.IsNullOrWhiteSpace(message.SchemaId))
                schemaIds.Add(message.SchemaId);

        if (document.TopicMappings.TryGetValue(channel.Name, out var topicMapping))
            schemaIds.UnionWith(topicMapping.SchemaMappings.Keys);

        return [.. schemaIds.Order(StringComparer.Ordinal)];
    }

    private static void AddSchemaRouteMapping(
        IDictionary<string, string> routesBySchema,
        string schemaId,
        string route)
    {
        if (!routesBySchema.TryGetValue(schemaId, out var existingRoute))
        {
            routesBySchema[schemaId] = route;
            return;
        }

        if (!string.Equals(existingRoute, route, StringComparison.Ordinal))
            throw new InvalidOperationException(
                $"Schema '{schemaId}' is assigned to multiple logical routes: '{existingRoute}' and '{route}'.");
    }

    private static IReadOnlyDictionary<string, string> BuildSchemaToTopicMap(
        IReadOnlyCollection<ContextPlan> contexts,
        RecoveryContract recovery)
    {
        var map = new Dictionary<string, string>(StringComparer.Ordinal);
        var messages = contexts
            .SelectMany(context => context.Messages)
            .ToDictionary(message => message.Name, message => message, StringComparer.Ordinal);
        var validationDestinations = recovery.Topics.Values
            .Select(policy => policy.ValidationRoute)
            .OfType<RecoveryValidationRoute>()
            .Where(route => string.Equals(
                route.Mode,
                "KafkaValidationTopic",
                StringComparison.Ordinal))
            .Select(route => route.Destination)
            .ToHashSet(StringComparer.Ordinal);

        foreach (var context in contexts)
        {
            foreach (var topicMessages in context.TopicMessages)
            {
                var topic = topicMessages.Key;
                if (validationDestinations.Contains(topic))
                    continue;

                foreach (var messageName in topicMessages.Value)
                {
                    if (!messages.TryGetValue(messageName, out var message))
                    {
                        continue;
                    }

                    if (string.IsNullOrWhiteSpace(message.SchemaId))
                    {
                        continue;
                    }

                    AddSchemaTopicMapping(map, message.SchemaId!, topic);
                }
            }

            foreach (var topicMapping in context.TopicMappings.Values)
            {
                if (validationDestinations.Contains(topicMapping.TopicName))
                    continue;

                foreach (var mapping in topicMapping.SchemaMappings)
                {
                    AddSchemaTopicMapping(map, mapping.Key, topicMapping.TopicName);
                }
            }
        }

        return map;
    }

    private static void AddSchemaTopicMapping(IDictionary<string, string> map, string schemaId, string topic)
    {
        if (map.TryGetValue(schemaId, out var existing))
        {
            if (string.Equals(existing, topic, StringComparison.Ordinal))
            {
                return;
            }

            throw new InvalidOperationException($"Schema '{schemaId}' is routed to multiple topics: '{existing}' and '{topic}'.");
        }

        map[schemaId] = topic;
    }

    private static string ResolveMessageContentType(AsyncApiMessage message, string? defaultContentType)
    {
        if (!string.IsNullOrWhiteSpace(message.ContentType))
        {
            return message.ContentType!;
        }

        if (!string.IsNullOrWhiteSpace(defaultContentType))
        {
            return defaultContentType!;
        }

        return "application/json";
    }

    private static IReadOnlyCollection<string> ResolveSupportedContentTypes(AsyncApiMessage message, string? defaultContentType)
    {
        var supported = message.SupportedContentTypes;
        if (supported.Count > 0)
        {
            return supported;
        }

        var fallback = ResolveMessageContentType(message, defaultContentType);
        return new[] { fallback };
    }

    private static int ResolveSchemaVersion(AsyncApiMessage message, IReadOnlyDictionary<string, AsyncApiSchema> schemas)
    {
        if (message.SchemaVersion.HasValue)
        {
            return message.SchemaVersion.Value;
        }

        if (string.IsNullOrWhiteSpace(message.PayloadSchemaName))
        {
            return 1;
        }

        if (!schemas.TryGetValue(message.PayloadSchemaName, out var schema) || schema.Schema is not JsonObject schemaObject)
        {
            return 1;
        }

        var resolvedVersion = TryResolveSchemaVersion(schemaObject);
        if (resolvedVersion.HasValue)
        {
            return resolvedVersion.Value;
        }

        return 1;
    }

    private static int? TryResolveSchemaVersion(JsonObject schemaObject)
    {
        var versionFromProperties = TryResolveVersionFromProperties(schemaObject["properties"] as JsonObject);
        if (versionFromProperties.HasValue)
        {
            return versionFromProperties;
        }

        if (schemaObject["allOf"] is JsonArray allOfArray)
        {
            foreach (var entry in allOfArray.OfType<JsonObject>())
            {
                var nestedVersion = TryResolveSchemaVersion(entry);
                if (nestedVersion.HasValue)
                {
                    return nestedVersion;
                }
            }
        }

        return null;
    }

    private static int? TryResolveVersionFromProperties(JsonObject? properties)
    {
        if (properties?.TryGetPropertyValue("version", out var versionNode) == true)
        {
            if (versionNode?["const"] is JsonValue constValue)
            {
                if (constValue.TryGetValue<int>(out var numericConst))
                {
                    return numericConst;
                }

                if (constValue.TryGetValue<string>(out var stringConst) && int.TryParse(stringConst, out var parsedConst))
                {
                    return parsedConst;
                }
            }

            if (versionNode?["enum"] is JsonArray enumArray && enumArray.Count == 1 && enumArray[0] is JsonValue enumValue)
            {
                if (enumValue.TryGetValue<int>(out var enumVersion))
                {
                    return enumVersion;
                }

                if (enumValue.TryGetValue<string>(out var stringEnum) && int.TryParse(stringEnum, out var parsedEnum))
                {
                    return parsedEnum;
                }
            }
        }

        return null;
    }

    private static string ResolveDefaultContentType(AsyncApiChannel channel, AsyncApiDocumentModel document)
    {
        foreach (var messageReference in channel.MessageReferences)
        {
            if (!document.Messages.TryGetValue(messageReference, out var message))
            {
                continue;
            }

            if (!string.IsNullOrWhiteSpace(message.ContentType))
            {
                return message.ContentType!;
            }
        }

        return document.DefaultContentType ?? "application/json";
    }

    private static IReadOnlyCollection<string> ResolveAllowedContentTypes(AsyncApiChannel channel, AsyncApiDocumentModel document)
    {
        var allowed = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var messageReference in channel.MessageReferences)
        {
            if (!document.Messages.TryGetValue(messageReference, out var message))
            {
                continue;
            }

            foreach (var contentType in ResolveSupportedContentTypes(message, document.DefaultContentType))
            {
                if (!string.IsNullOrWhiteSpace(contentType))
                {
                    allowed.Add(contentType);
                }
            }
        }

        if (allowed.Count == 0 && !string.IsNullOrWhiteSpace(document.DefaultContentType))
        {
            allowed.Add(document.DefaultContentType!);
        }

        return allowed.OrderBy(value => value, StringComparer.OrdinalIgnoreCase).ToList();
    }

    private string ResolveContext(AsyncApiChannel channel)
    {
        var context = NameFormatter.NormalizeContextName(channel.Context, _options.DefaultContext);
        if (!string.Equals(context, NameFormatter.NormalizeContextName(_options.DefaultContext, _options.DefaultContext), StringComparison.Ordinal))
        {
            return context;
        }

        var derived = _options.ResolveContextFromChannel(channel.Name);
        return NameFormatter.NormalizeContextName(derived, _options.DefaultContext);
    }

    private string DetermineSchemaContext(
        AsyncApiSchema schema,
        AsyncApiDocumentModel document,
        IReadOnlyDictionary<string, HashSet<string>> messageContexts,
        IReadOnlyCollection<AsyncApiMessage> usedMessages)
    {
        if (!string.IsNullOrWhiteSpace(schema.BoundedContext))
        {
            return NameFormatter.NormalizeContextName(schema.BoundedContext, _options.DefaultContext);
        }

        var contexts = usedMessages
            .Where(message => string.Equals(message.PayloadSchemaName, schema.Name, StringComparison.Ordinal))
            .SelectMany(message => messageContexts.TryGetValue(message.Name, out var candidates) ? (IEnumerable<string>)candidates : Array.Empty<string>())
            .ToList();

        if (contexts.Count > 0)
        {
            var first = contexts.OrderBy(value => value, StringComparer.OrdinalIgnoreCase).First();
            return NameFormatter.NormalizeContextName(first, _options.DefaultContext);
        }

        var schemaContexts = usedMessages
            .Where(message => string.Equals(message.PayloadSchemaName, schema.Name, StringComparison.Ordinal))
            .Select(message => message.SchemaId)
            .Where(schemaId => !string.IsNullOrWhiteSpace(schemaId))
            .Select(schemaId => _options.ResolveContextFromChannel(schemaId))
            .Where(context => !string.IsNullOrWhiteSpace(context))
            .Select(context => NameFormatter.NormalizeContextName(context, _options.DefaultContext))
            .ToList();

        if (schemaContexts.Count > 0)
        {
            var first = schemaContexts.OrderBy(value => value, StringComparer.OrdinalIgnoreCase).First();
            return first;
        }

        var derived = _options.ResolveContextFromChannel(schema.Name);
        return NameFormatter.NormalizeContextName(derived, _options.DefaultContext);
    }

    private string DetermineMessageContext(AsyncApiMessage message, IReadOnlyDictionary<string, HashSet<string>> messageContexts)
    {
        if (messageContexts.TryGetValue(message.Name, out var contexts) && contexts.Count > 0)
        {
            var first = contexts.OrderBy(value => value, StringComparer.OrdinalIgnoreCase).First();
            return NameFormatter.NormalizeContextName(first, _options.DefaultContext);
        }

        if (!string.IsNullOrWhiteSpace(message.SchemaId))
        {
            var derivedFromSchema = _options.ResolveContextFromChannel(message.SchemaId);
            return NameFormatter.NormalizeContextName(derivedFromSchema, _options.DefaultContext);
        }

        var derived = _options.ResolveContextFromChannel(message.Name);
        return NameFormatter.NormalizeContextName(derived, _options.DefaultContext);
    }

    private static bool IsPayloadSchema(AsyncApiSchema schema, IReadOnlyCollection<AsyncApiMessage> usedMessages) =>
        usedMessages.Any(message => string.Equals(message.PayloadSchemaName, schema.Name, StringComparison.Ordinal));

    private static HashSet<string> CollectDependencies(
        string schemaName,
        IReadOnlyDictionary<string, AsyncApiSchema> schemas)
    {
        var visited = new HashSet<string>(StringComparer.Ordinal);

        void Visit(string target)
        {
            if (!visited.Add(target)) return;
            if (!schemas.TryGetValue(target, out var schema)) return;

            foreach (var dependency in ExtractDefinitionReferences(schema.Schema))
            {
                Visit(dependency);
            }
        }

        Visit(schemaName);
        visited.Remove(schemaName);

        return visited;
    }

    private static IEnumerable<string> ExtractDefinitionReferences(JsonObject schema)
    {
        var stack = new Stack<JsonNode?>();
        stack.Push(schema);

        while (stack.Count > 0)
        {
            var current = stack.Pop();
            if (current is null) continue;

            if (current is JsonObject obj)
            {
                foreach (var property in obj)
                {
                    if (property.Key == "$ref" && property.Value is JsonValue value)
                    {
                        var reference = value.GetValue<string>();
                        const string prefix = "#/definitions/";
                        if (reference.StartsWith(prefix, StringComparison.Ordinal))
                        {
                            yield return reference[prefix.Length..];
                        }
                    }

                    stack.Push(property.Value);
                }
            }
            else if (current is JsonArray array)
            {
                foreach (var item in array)
                {
                    stack.Push(item);
                }
            }
        }
    }

    private static AsyncApiSchema ResolveSchema(string name, IReadOnlyDictionary<string, AsyncApiSchema> schemas)
    {
        if (schemas.TryGetValue(name, out var schema)) return schema;

        throw new InvalidOperationException($"Schema '{name}' could not be resolved from the AsyncAPI document.");
    }

    private Dictionary<string, HashSet<string>> BuildMessageContexts(AsyncApiDocumentModel document)
    {
        var result = new Dictionary<string, HashSet<string>>(StringComparer.Ordinal);

        foreach (var channel in document.Channels.Values)
        {
            var contextName = ResolveContext(channel);
            foreach (var messageReference in channel.MessageReferences)
            {
                var normalized = NameFormatter.NormalizeContextName(contextName, _options.DefaultContext);
                var contexts = result.GetValueOrDefault(messageReference) ?? new HashSet<string>(StringComparer.Ordinal);
                contexts.Add(normalized);
                result[messageReference] = contexts;
            }
        }

        return result;
    }

    private static void ValidateSharedTopicTopology(IEnumerable<AsyncApiChannel> channels)
    {
        var owners = new Dictionary<string, AsyncApiChannel>(StringComparer.Ordinal);

        foreach (var channel in channels.OrderBy(candidate => candidate.Name, StringComparer.Ordinal))
        {
            if (!owners.TryGetValue(channel.TopicName, out var existing))
            {
                owners[channel.TopicName] = channel;
                continue;
            }

            var conflicts = new List<string>();
            if (existing.Partitions != channel.Partitions)
                conflicts.Add(nameof(channel.Partitions));

            if (existing.Replicas != channel.Replicas)
                conflicts.Add(nameof(channel.Replicas));

            if (!TopicConfigurationsEqual(existing.TopicConfiguration, channel.TopicConfiguration))
                conflicts.Add(nameof(channel.TopicConfiguration));

            if (conflicts.Count > 0)
            {
                throw new InvalidOperationException(
                    $"Channels '{existing.Name}' and '{channel.Name}' share Kafka topic '{channel.TopicName}' " +
                    $"but define conflicting physical topology: {string.Join(", ", conflicts)}.");
            }
        }
    }

    private static bool TopicConfigurationsEqual(
        KafkaTopicConfiguration? left,
        KafkaTopicConfiguration? right)
    {
        if (ReferenceEquals(left, right))
            return true;

        if (left is null || right is null || left.Properties.Count != right.Properties.Count)
            return false;

        return left.Properties.All(pair =>
            right.Properties.TryGetValue(pair.Key, out var value)
            && string.Equals(pair.Value, value, StringComparison.Ordinal));
    }

    private ContextPlanBuilder GetBuilder(IDictionary<string, ContextPlanBuilder> map, string contextName)
    {
        if (map.TryGetValue(contextName, out var builder)) return builder;

        builder = new ContextPlanBuilder(
            contextName,
            _options.RootNamespace,
            _options.ValidatorRootNamespace,
            _options.IncludesProfile(GenerationProfileNames.OmniV1));
        map[contextName] = builder;
        return builder;
    }

    private sealed class ContextPlanBuilder(
        string contextName,
        string rootNamespace,
        string? validatorRootNamespace,
        bool applyOmniV1Envelope)
    {
        private readonly Dictionary<string, ChannelContentTypePlan> _channelContentTypes = new(StringComparer.Ordinal);
        private readonly Dictionary<string, SchemaPlan> _schemas = new(StringComparer.Ordinal);
        private readonly Dictionary<string, HashSet<string>> _topicMessages = new(StringComparer.Ordinal);
        private readonly Dictionary<string, MessagePlan> _messages = new(StringComparer.Ordinal);
        private readonly Dictionary<string, AsyncApiTopicMapping> _topicMappings = new(StringComparer.Ordinal);

        public string ContextName { get; } = contextName;

        private string ModelNamespace { get; } = string.IsNullOrWhiteSpace(rootNamespace)
            ? contextName
            : $"{rootNamespace}.{contextName}";

        private string? ValidatorNamespaceOverride { get; } = string.IsNullOrWhiteSpace(validatorRootNamespace)
            ? null
            : $"{validatorRootNamespace}.{contextName}";

        public HashSet<string> Topics { get; } = new(StringComparer.Ordinal);

        public HashSet<string> MessageNames { get; } = new(StringComparer.Ordinal);
        private readonly Dictionary<string, TopicPlan> _topicPlans = new(StringComparer.Ordinal);

        public void AddTopicMessages(string topicName, IEnumerable<string> messageReferences)
        {
            var messages = _topicMessages.GetValueOrDefault(topicName) ?? new HashSet<string>(StringComparer.Ordinal);
            foreach (var message in messageReferences)
            {
                messages.Add(message);
            }

            _topicMessages[topicName] = messages;
        }

        public void AddTopicPlan(
            string topicName,
            string defaultContentType,
            IReadOnlyCollection<string> allowedContentTypes,
            bool isSensitive,
            bool requiresConsumerIdempotency,
            string? idempotencyKey,
            PartitionKeyPolicy partitionKeyPolicy,
            int? partitions,
            short? replicas,
            KafkaTopicConfiguration? topicConfiguration,
            RecoveryTopicPolicy recovery)
        {
            if (_topicPlans.TryGetValue(topicName, out var existing))
            {
                _topicPlans[topicName] = existing with { IsSensitive = existing.IsSensitive || isSensitive };
                return;
            }

            _topicPlans[topicName] = new TopicPlan(
                topicName,
                defaultContentType,
                allowedContentTypes,
                isSensitive,
                requiresConsumerIdempotency,
                idempotencyKey,
                partitionKeyPolicy,
                partitions,
                replicas,
                topicConfiguration,
                recovery);
        }

        public void AddMessage(MessagePlan plan)
        {
            if (_messages.ContainsKey(plan.Name)) return;
            _messages[plan.Name] = plan;
        }

        public void AddChannelContentTypePlan(
            string channelName,
            string defaultContentType,
            IReadOnlyCollection<string> allowedContentTypes)
        {
            _channelContentTypes[channelName] = new ChannelContentTypePlan(
                defaultContentType,
                allowedContentTypes);
        }

        public void AddTopicMapping(AsyncApiTopicMapping mapping)
        {
            _topicMappings[mapping.ChannelName] = mapping;
        }

        public void AddSchema(
            AsyncApiSchema schema,
            Func<string, IReadOnlyCollection<string>> dependencyCollector,
            Func<string, AsyncApiSchema> dependencyProvider,
            Func<AsyncApiSchema, ContextPlanBuilder> contextResolver,
            bool isPrimary)
        {
            if (_schemas.ContainsKey(schema.Name)) return;

            var dependencies = dependencyCollector(schema.Name);
            var normalizedSchema = NormalizeSchema(schema.Name, schema.Schema, applyOmniV1Envelope);
            var normalizedFieldIds = NormalizeFieldIds(schema, normalizedSchema);
            var isExternal = IsExternal(schema);
            _schemas[schema.Name] = new SchemaPlan(schema.Name, normalizedSchema, dependencies, isPrimary, isExternal, normalizedFieldIds)
            {
                ValidatorContextNamespace = isExternal ? null : ValidatorNamespaceOverride
            };

            foreach (var dependency in dependencies)
            {
                var target = dependencyProvider(dependency);
                var targetBuilder = contextResolver(target);

                if (!ReferenceEquals(targetBuilder, this))
                {
                    var placeholder = NormalizeSchema(target.Name, target.Schema, applyOmniV1Envelope);
                    placeholder["x-csharp-type"] = $"{targetBuilder.ModelNamespace}.{target.Name}";
                    _schemas.TryAdd(target.Name, new SchemaPlan(
                        target.Name,
                        placeholder,
                        dependencyCollector(target.Name),
                        false,
                        true,
                        new Dictionary<string, int>(StringComparer.Ordinal))
                    {
                        ValidatorContextNamespace = targetBuilder.ValidatorNamespaceOverride
                    });
                }

                targetBuilder.AddSchema(target, dependencyCollector, dependencyProvider, contextResolver, isPrimary: false);
            }
        }

        public ContextPlan Build()
        {
            var orderedSchemas = _schemas.Values
                .OrderBy(schema => schema.IsPrimary ? 0 : 1)
                .ThenBy(schema => schema.Name, StringComparer.Ordinal)
                .ToList();

            var topics = Topics
                .OrderBy(topic => topic, StringComparer.Ordinal)
                .ToList();

            var topicPlans = _topicPlans
                .OrderBy(pair => pair.Key, StringComparer.Ordinal)
                .ToDictionary(pair => pair.Key, pair => pair.Value, StringComparer.Ordinal);

            var topicMessages = _topicMessages.ToDictionary(
                pair => pair.Key,
                pair => (IReadOnlyCollection<string>)pair.Value.OrderBy(message => message, StringComparer.Ordinal).ToList(),
                StringComparer.Ordinal);

            var topicMappings = _topicMappings
                .OrderBy(pair => pair.Key, StringComparer.Ordinal)
                .ToDictionary(pair => pair.Key, pair => pair.Value, StringComparer.Ordinal);

            var channelContentTypes = _channelContentTypes
                .OrderBy(pair => pair.Key, StringComparer.Ordinal)
                .ToDictionary(pair => pair.Key, pair => pair.Value, StringComparer.Ordinal);

            var messages = _messages.Values
                .OrderBy(message => message.Name, StringComparer.Ordinal)
                .ToList();

            return new ContextPlan(
                ContextName,
                ModelNamespace,
                topics,
                topicPlans,
                MessageNames,
                topicMessages,
                topicMappings,
                channelContentTypes,
                messages,
                orderedSchemas);
        }

        private static bool IsExternal(AsyncApiSchema schema) =>
            schema.Schema is JsonObject obj && obj.ContainsKey("x-csharp-type");

        private static IReadOnlyDictionary<string, int> NormalizeFieldIds(AsyncApiSchema schema, JsonObject normalizedSchema)
        {
            if (schema.FieldIds.Count == 0)
            {
                return new Dictionary<string, int>(StringComparer.Ordinal);
            }

            var declaredProperties = new HashSet<string>(StringComparer.Ordinal);
            var stack = new Stack<JsonObject>();
            stack.Push(normalizedSchema);

            while (stack.Count > 0)
            {
                var current = stack.Pop();

                if (current.TryGetPropertyValue("properties", out var propertiesNode) && propertiesNode is JsonObject properties)
                {
                    foreach (var property in properties)
                    {
                        declaredProperties.Add(property.Key);
                    }
                }

                if (current.TryGetPropertyValue("allOf", out var allOfNode) && allOfNode is JsonArray allOfArray)
                {
                    foreach (var entry in allOfArray.OfType<JsonObject>())
                    {
                        stack.Push(entry);
                    }
                }
            }

            var filtered = new Dictionary<string, int>(StringComparer.Ordinal);
            foreach (var pair in schema.FieldIds)
            {
                if (!declaredProperties.Contains(pair.Key))
                {
                    continue;
                }

                filtered[pair.Key] = pair.Value;
            }

            return filtered;
        }

        private static JsonObject NormalizeSchema(
            string schemaName,
            JsonObject schema,
            bool applyOmniV1Envelope)
        {
            if (!applyOmniV1Envelope
                || string.Equals(schemaName, "EventEnvelope", StringComparison.Ordinal))
                return schema.DeepClone().AsObject();

            var clone = schema.DeepClone().AsObject();
            RemoveEnvelopeMetadata(clone);
            return clone;
        }

        private static void RemoveEnvelopeMetadata(JsonObject schema)
        {
            var stack = new Stack<JsonNode?>();
            stack.Push(schema);

            while (stack.Count > 0)
            {
                var current = stack.Pop();
                if (current is not JsonObject obj) continue;

                if (obj.TryGetPropertyValue("properties", out var propertiesNode) && propertiesNode is JsonObject properties)
                {
                    properties.Remove("schemaId");
                    properties.Remove("eventType");
                }

                if (obj.TryGetPropertyValue("required", out var requiredNode) && requiredNode is JsonArray required)
                {
                    var remaining = required
                        .OfType<JsonValue>()
                        .Select(value => value.GetValue<string>())
                        .Where(value => !string.Equals(value, "schemaId", StringComparison.Ordinal) && !string.Equals(value, "eventType", StringComparison.Ordinal))
                        .ToList();

                    obj["required"] = new JsonArray(remaining.Select(static value => JsonValue.Create(value)).ToArray());
                }

                foreach (var child in obj.Select<KeyValuePair<string, JsonNode?>, JsonNode?>(static pair => pair.Value))
                {
                    stack.Push(child);
                }

                if (obj.TryGetPropertyValue("allOf", out var allOfNode) && allOfNode is JsonArray allOfArray)
                {
                    foreach (var item in allOfArray)
                    {
                        stack.Push(item);
                    }
                }
            }
        }
    }

}
