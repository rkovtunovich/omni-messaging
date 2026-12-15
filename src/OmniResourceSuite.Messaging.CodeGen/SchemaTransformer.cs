using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Nodes;
using YamlDotNet.Serialization;

namespace OmniResourceSuite.Messaging.CodeGen;

/// <summary>
/// Transforms AsyncAPI schemas into a normalized in-memory model for generation.
/// </summary>
/// <remarks>
/// A <see cref="FieldIdManifest"/> should be supplied so stable numeric identifiers can be reused across runs.
/// The manifest parameter is optional for backward compatibility; omitting it creates a transient manifest that is
/// not persisted.
/// </remarks>
public sealed class SchemaTransformer(
    FieldIdManifest? fieldIdManifest = null,
    SchemaTransformationOptions? options = null)
{
    private readonly FieldIdManifest _fieldIdManifest = fieldIdManifest ?? FieldIdManifest.CreateInMemory();
    private readonly SchemaTransformationOptions transformationOptions = options ?? new SchemaTransformationOptions();

    public async Task<AsyncApiDocumentModel> LoadAsync(string path, CancellationToken cancellationToken = default)
    {
        if (!File.Exists(path))
        {
            throw new FileNotFoundException($"AsyncAPI specification not found at {path}.");
        }

        var yamlText = await File.ReadAllTextAsync(path, cancellationToken);
        var deserializer = new DeserializerBuilder().IgnoreUnmatchedProperties().Build();
        var yamlObject = deserializer.Deserialize(new StringReader(yamlText)) ?? new object();
        var jsonText = JsonSerializer.Serialize(yamlObject);
        var root = JsonNode.Parse(jsonText)?.AsObject() ?? throw new InvalidOperationException("Unable to parse AsyncAPI document.");

        var specDirectory = Path.GetDirectoryName(path) ?? Environment.CurrentDirectory;
        InlineExternalReferences(root, specDirectory, new Dictionary<string, JsonObject>(StringComparer.OrdinalIgnoreCase));

        RewriteSchemaReferences(root);

        var defaultContentType = AsyncApiReferenceUtilities.ReadString(root, "defaultContentType");
        var headerNames = ExtractOmniHeaderNames(root);
        var channels = ExtractChannels(root, transformationOptions.RequireKafkaContract);
        var messages = ExtractMessages(root, defaultContentType);
        var schemas = ExtractSchemas(root);
        var topicMappings = ExtractTopicMappings(channels, messages, schemas);
        var recovery = RecoveryContractParser.Parse(root, channels, transformationOptions.RequireKafkaContract);

        return new AsyncApiDocumentModel(
            defaultContentType,
            headerNames,
            channels,
            messages,
            schemas,
            topicMappings,
            recovery);
    }

    private static IReadOnlyDictionary<string, AsyncApiChannel> ExtractChannels(
        JsonObject root,
        bool requireKafkaContract)
    {
        var result = new Dictionary<string, AsyncApiChannel>(StringComparer.Ordinal);
        if (root.TryGetPropertyValue("channels", out var channelsNode) && channelsNode is JsonObject channels)
        {
            foreach (var channel in channels)
            {
                if (channel.Value is not JsonObject channelObject) continue;

                var context = AsyncApiReferenceUtilities.ReadString(channelObject["x-omni-context"], "boundedContext");
                var kafkaBindings = channelObject["bindings"]?["kafka"] as JsonObject;
                if (requireKafkaContract)
                    ValidateKafkaBinding(channel.Key, kafkaBindings);

                var topic = AsyncApiReferenceUtilities.ReadString(kafkaBindings, "topic") ?? channel.Key;
                var messageReferences = new HashSet<string>(StringComparer.Ordinal);
                var isSensitive = ParseBooleanExtension(channelObject, "x-omni-sensitive", channel.Key);
                var isRecoveryValidationRoute = ParseBooleanExtension(
                    channelObject,
                    "x-omni-recoveryValidationRoute",
                    channel.Key);
                var consumerIdempotency = ParseConsumerIdempotency(
                    AsyncApiReferenceUtilities.ReadString(channelObject, "x-omni-consumerIdempotency"),
                    channel.Key);
                var idempotencyKey = AsyncApiReferenceUtilities.ReadString(channelObject, "x-omni-idempotency-key");
                var partitionKeyPolicy = ParsePartitionKeyPolicy(channelObject, channel.Key);

                var partitions = ReadInt(kafkaBindings?["partitions"]);
                var replicas = ReadShort(kafkaBindings?["replicas"]);
                var topicConfiguration = ExtractTopicConfiguration(kafkaBindings?["topicConfiguration"]);

                AppendMessageReference(channelObject["publish"], messageReferences);
                AppendMessageReference(channelObject["subscribe"], messageReferences);

                result[channel.Key] = new AsyncApiChannel(
                    channel.Key,
                    topic,
                    context,
                    messageReferences,
                    partitions,
                    replicas,
                    topicConfiguration,
                    isSensitive,
                    isRecoveryValidationRoute,
                    consumerIdempotency,
                    idempotencyKey,
                    partitionKeyPolicy);
            }
        }

        return result;
    }

    private static bool ParseBooleanExtension(
        JsonObject channel,
        string extensionName,
        string channelName)
    {
        if (!channel.TryGetPropertyValue(extensionName, out var node))
            return false;

        if (node is JsonValue value)
        {
            if (value.TryGetValue<bool>(out var booleanValue))
                return booleanValue;

            if (value.TryGetValue<string>(out var stringValue)
                && bool.TryParse(stringValue, out booleanValue))
                return booleanValue;
        }

        throw new InvalidOperationException(
            $"Channel '{channelName}' has invalid {extensionName} value '{node}'.");
    }

    private static void ValidateKafkaBinding(string channelName, JsonObject? kafkaBindings)
    {
        if (kafkaBindings is null)
            throw new InvalidOperationException(
                $"Kafka profile requires channel '{channelName}' to declare bindings.kafka.");

        if (string.IsNullOrWhiteSpace(AsyncApiReferenceUtilities.ReadString(kafkaBindings, "topic")))
            throw new InvalidOperationException(
                $"Kafka profile requires channel '{channelName}' to declare bindings.kafka.topic.");

        if (ReadInt(kafkaBindings["partitions"]) is not > 0)
            throw new InvalidOperationException(
                $"Kafka profile requires channel '{channelName}' to declare a positive bindings.kafka.partitions value.");

        if (ReadShort(kafkaBindings["replicas"]) is not > 0)
            throw new InvalidOperationException(
                $"Kafka profile requires channel '{channelName}' to declare a positive bindings.kafka.replicas value.");

        if (kafkaBindings["topicConfiguration"] is not JsonObject { Count: > 0 })
            throw new InvalidOperationException(
                $"Kafka profile requires channel '{channelName}' to declare bindings.kafka.topicConfiguration.");
    }

    private static IReadOnlyDictionary<string, AsyncApiMessage> ExtractMessages(JsonObject root, string? defaultContentType)
    {
        var result = new Dictionary<string, AsyncApiMessage>(StringComparer.Ordinal);
        if (root["components"] is not JsonObject components || components["messages"] is not JsonObject messages)
        {
            return result;
        }

        foreach (var message in messages)
        {
            if (message.Value is not JsonObject messageObject) continue;

            var payloadRef = AsyncApiReferenceUtilities.ReadString(messageObject["payload"], "$ref");
            var schemaId = AsyncApiReferenceUtilities.ReadString(messageObject, "x-omni-schema-id")
                ?? AsyncApiReferenceUtilities.ReadString(messageObject, "messageId")
                ?? message.Key;
            var payloadSchemaName = AsyncApiReferenceUtilities.ExtractDefinitionName(payloadRef);
            var contentType = AsyncApiReferenceUtilities.ReadString(messageObject, "contentType") ?? defaultContentType;
            var allowedContentTypes = ExtractAllowedContentTypes(message.Key, messageObject, contentType);
            var schemaVersion = ReadInt(messageObject["x-omni-schema-version"]) ?? 1;
            result[message.Key] = new AsyncApiMessage(message.Key, schemaId, payloadRef, payloadSchemaName, contentType, allowedContentTypes, schemaVersion);
        }

        return result;
    }

    private static IReadOnlyCollection<string> ExtractAllowedContentTypes(string messageName, JsonObject messageObject, string? defaultContentType)
    {
        static IReadOnlyCollection<string> ExtractContentTypes(JsonObject source, string propertyName)
        {
            if (source.TryGetPropertyValue(propertyName, out var supported) && supported is JsonArray array)
            {
                return array
                    .OfType<JsonValue>()
                    .Select(value => value.TryGetValue<string>(out var contentType) ? contentType : null)
                    .Where(value => !string.IsNullOrWhiteSpace(value))
                    .Cast<string>()
                    .Distinct(StringComparer.OrdinalIgnoreCase)
                    .ToList();
            }

            return Array.Empty<string>();
        }

        var allowedContentTypes = ExtractContentTypes(messageObject, "x-omni-allowedContentTypes");
        if (allowedContentTypes.Count > 0)
        {
            return allowedContentTypes;
        }

        var supportedContentTypes = ExtractContentTypes(messageObject, "x-omni-supported-content-types");
        if (supportedContentTypes.Count > 0)
        {
            Console.Error.WriteLine(
                $"warning: [deprecation] Message '{messageName}' uses x-omni-supported-content-types. " +
                "Use x-omni-allowedContentTypes instead; support for the legacy flag will be removed.");
            return supportedContentTypes;
        }

        if (!string.IsNullOrWhiteSpace(defaultContentType))
        {
            return new[] { defaultContentType! };
        }

        return Array.Empty<string>();
    }

    private IReadOnlyDictionary<string, AsyncApiSchema> ExtractSchemas(JsonObject root)
    {
        var result = new Dictionary<string, AsyncApiSchema>(StringComparer.Ordinal);
        if (root["components"] is not JsonObject components || components["schemas"] is not JsonObject schemas)
        {
            return result;
        }

        var schemaCatalog = schemas
            .Where(pair => pair.Value is JsonObject)
            .ToDictionary(pair => pair.Key, pair => (JsonObject)pair.Value!, StringComparer.Ordinal);

        foreach (var schema in schemaCatalog.OrderBy(pair => pair.Key, StringComparer.Ordinal))
        {
            var boundedContext = AsyncApiReferenceUtilities.ReadString(schema.Value["x-omni-context"], "boundedContext");
            var fieldIds = _fieldIdManifest.Resolve(schema.Key, schema.Value, schemaCatalog);
            result[schema.Key] = new AsyncApiSchema(schema.Key, schema.Value, boundedContext, fieldIds);
        }

        foreach (var schema in result.Values.OrderBy(schema => schema.Name, StringComparer.Ordinal))
        {
            var baseSchemaName = ExtractDirectBaseSchemaName(schema.Name, schema.Schema);
            int? subtypeFieldNumber = baseSchemaName is null
                ? null
                : _fieldIdManifest.ResolveProtobufSubtypeFieldNumber(baseSchemaName, schema.Name);
            var enumDefaults = ExtractProtobufEnumDefaults(schema, schemaCatalog);
            result[schema.Name] = schema with
            {
                ProtobufMetadata = new ProtobufSchemaMetadata(baseSchemaName, subtypeFieldNumber, enumDefaults)
            };
        }

        return result;
    }

    private static string? ExtractDirectBaseSchemaName(string schemaName, JsonObject schema)
    {
        if (schema["allOf"] is not JsonArray allOf)
            return null;

        var references = allOf
            .OfType<JsonObject>()
            .Select(item => AsyncApiReferenceUtilities.ReadString(item, "$ref"))
            .Where(reference => !string.IsNullOrWhiteSpace(reference))
            .Select(AsyncApiReferenceUtilities.ExtractDefinitionName)
            .Where(name => !string.IsNullOrWhiteSpace(name))
            .Cast<string>()
            .Distinct(StringComparer.Ordinal)
            .ToArray();

        return references switch
        {
            [] => null,
            [var single] => single,
            _ => throw new InvalidOperationException(
                $"Schema '{schemaName}' uses unsupported multiple inheritance: {string.Join(", ", references)}.")
        };
    }

    private static IReadOnlyCollection<ProtobufEnumDefaultMetadata> ExtractProtobufEnumDefaults(
        AsyncApiSchema schema,
        IReadOnlyDictionary<string, JsonObject> schemaCatalog)
    {
        var defaults = new List<ProtobufEnumDefaultMetadata>();
        var stack = new Stack<JsonObject>();
        stack.Push(schema.Schema);

        while (stack.Count > 0)
        {
            var current = stack.Pop();
            if (current["properties"] is JsonObject properties)
            {
                foreach (var property in properties.OrderBy(pair => pair.Key, StringComparer.Ordinal))
                {
                    if (property.Value is not JsonObject propertySchema
                        || !schema.FieldIds.TryGetValue(property.Key, out var fieldNumber))
                        continue;

                    var enumDefault = ExtractProtobufEnumDefault(
                        schema.Name,
                        property.Key,
                        propertySchema,
                        fieldNumber,
                        schemaCatalog);
                    if (enumDefault is not null)
                        defaults.Add(enumDefault);
                }
            }

            if (current["allOf"] is JsonArray allOf)
                foreach (var item in allOf.OfType<JsonObject>().Where(item => item["$ref"] is null))
                    stack.Push(item);
        }

        return [.. defaults.OrderBy(item => item.FieldNumber)];
    }

    private static ProtobufEnumDefaultMetadata? ExtractProtobufEnumDefault(
        string schemaName,
        string propertyName,
        JsonObject propertySchema,
        int fieldNumber,
        IReadOnlyDictionary<string, JsonObject> schemaCatalog)
    {
        var reference = AsyncApiReferenceUtilities.ReadString(propertySchema, "$ref");
        var enumSchemaName = AsyncApiReferenceUtilities.ExtractDefinitionName(reference);
        if (!string.IsNullOrWhiteSpace(enumSchemaName)
            && schemaCatalog.TryGetValue(enumSchemaName, out var enumSchema)
            && enumSchema["enum"] is JsonArray)
            return new ProtobufEnumDefaultMetadata(fieldNumber, enumSchemaName, -1);

        if (propertySchema["enum"] is not JsonArray inlineEnum)
            return null;

        var inlineEnumTypeName = AsyncApiReferenceUtilities.ReadString(propertySchema, "title");
        if (string.IsNullOrWhiteSpace(inlineEnumTypeName))
        {
            inlineEnumTypeName = $"{schemaName}{NameFormatter.ToPascalCase(propertyName)}";
            propertySchema["title"] = inlineEnumTypeName;
        }

        var defaultValue = ResolveInlineEnumDefaultValue(
            schemaName,
            propertyName,
            propertySchema,
            inlineEnum);
        return new ProtobufEnumDefaultMetadata(fieldNumber, inlineEnumTypeName, defaultValue, true);
    }

    private static int ResolveInlineEnumDefaultValue(
        string schemaName,
        string propertyName,
        JsonObject propertySchema,
        JsonArray enumValues)
    {
        if (propertySchema["default"] is null)
            return -1;

        if (propertySchema["default"] is not JsonValue defaultNode
            || !defaultNode.TryGetValue<string>(out var declaredDefault))
            throw new InvalidOperationException(
                $"Inline enum property '{schemaName}.{propertyName}' must declare its default as a string enum value.");

        for (var index = 0; index < enumValues.Count; index++)
            if (enumValues[index] is JsonValue enumNode
                && enumNode.TryGetValue<string>(out var enumValue)
                && string.Equals(enumValue, declaredDefault, StringComparison.Ordinal))
                return index;

        throw new InvalidOperationException(
            $"Inline enum property '{schemaName}.{propertyName}' declares unknown default '{declaredDefault}'.");
    }

    private static OmniHeaderNames ExtractOmniHeaderNames(JsonObject root)
    {
        if (root["components"] is not JsonObject components || components["schemas"] is not JsonObject schemas)
        {
            return new OmniHeaderNames("omni.contentType", "omni.schemaId", "omni.schemaVersion");
        }

        schemas.TryGetPropertyValue("OmniEventHeaders", out var omniHeadersNode);
        schemas.TryGetPropertyValue("omnieventheaders", out var omniHeadersLowerNode);

        var headers = omniHeadersNode as JsonObject ?? omniHeadersLowerNode as JsonObject;
        if (headers is null)
        {
            return new OmniHeaderNames("omni.contentType", "omni.schemaId", "omni.schemaVersion");
        }
        if (headers["properties"] is not JsonObject properties)
        {
            return new OmniHeaderNames("omni.contentType", "omni.schemaId", "omni.schemaVersion");
        }

        var contentType = properties
            .Select(pair => pair.Key)
            .FirstOrDefault(name => name.Contains("contentType", StringComparison.OrdinalIgnoreCase))
            ?? "omni.contentType";
        var schemaId = properties
            .Select(pair => pair.Key)
            .FirstOrDefault(name => name.Contains("schemaId", StringComparison.OrdinalIgnoreCase))
            ?? "omni.schemaId";
        var schemaVersion = properties
            .Select(pair => pair.Key)
            .FirstOrDefault(name => name.Contains("schemaVersion", StringComparison.OrdinalIgnoreCase))
            ?? "omni.schemaVersion";

        return new OmniHeaderNames(contentType, schemaId, schemaVersion);
    }

    private static void AppendMessageReference(JsonNode? operationNode, ISet<string> accumulator)
    {
        if (operationNode is not JsonObject operation) return;

        AppendMessageRefFromNode(operation["message"], accumulator);
    }

    private static void AppendMessageRefFromNode(JsonNode? messageNode, ISet<string> accumulator)
    {
        if (messageNode is null) return;

        if (messageNode is JsonObject { } messageObject)
        {
            if (messageObject["$ref"] is not null)
            {
                AddMessageReference(messageObject["$ref"], accumulator);
            }

            if (messageObject.TryGetPropertyValue("oneOf", out var oneOfNode) && oneOfNode is JsonArray oneOfArray)
            {
                foreach (var option in oneOfArray)
                {
                    AddMessageReference(option?["$ref"], accumulator);
                }
            }

            return;
        }

        if (messageNode is JsonValue directReference)
        {
            AddMessageReference(directReference, accumulator);
            return;
        }

        AddMessageReference(messageNode["$ref"], accumulator);
    }

    private static void AddMessageReference(JsonNode? referenceNode, ISet<string> accumulator)
    {
        if (referenceNode is not JsonValue referenceValue) return;

        var reference = referenceValue.GetValue<string>();
        var name = ExtractMessageName(reference);
        if (!string.IsNullOrWhiteSpace(name))
        {
            accumulator.Add(name);
        }
    }

    private static KafkaTopicConfiguration? ExtractTopicConfiguration(JsonNode? node)
    {
        if (node is not JsonObject configuration || configuration.Count == 0) return null;

        var properties = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var pair in configuration.OrderBy(pair => pair.Key, StringComparer.Ordinal))
        {
            properties[pair.Key] = NormalizeTopicConfigurationValue(pair.Value);
        }

        return new KafkaTopicConfiguration(properties);
    }

    private static string NormalizeTopicConfigurationValue(JsonNode? value) => value switch
    {
        null => string.Empty,
        JsonValue jsonValue when jsonValue.TryGetValue<string>(out var stringValue) => stringValue,
        JsonValue jsonValue when jsonValue.TryGetValue<long>(out var longValue) => longValue.ToString(CultureInfo.InvariantCulture),
        JsonValue jsonValue when jsonValue.TryGetValue<decimal>(out var decimalValue) => decimalValue.ToString(CultureInfo.InvariantCulture),
        JsonValue jsonValue when jsonValue.TryGetValue<double>(out var doubleValue) => doubleValue.ToString(CultureInfo.InvariantCulture),
        JsonValue jsonValue when jsonValue.TryGetValue<bool>(out var boolValue) => boolValue ? "true" : "false",
        JsonArray array => string.Join(",", array.Select(NormalizeTopicConfigurationValue)),
        JsonObject obj => string.Join(";", obj.OrderBy(pair => pair.Key, StringComparer.Ordinal)
            .Select(pair => $"{pair.Key}={NormalizeTopicConfigurationValue(pair.Value)}")),
        _ => value.ToJsonString()
    };

    private static int? ReadInt(JsonNode? node)
    {
        if (node is null) return null;

        var text = node.ToJsonString().Trim('"');
        return int.TryParse(text, NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsed)
            ? parsed
            : null;
    }

    private static short? ReadShort(JsonNode? node)
    {
        if (node is null) return null;

        var text = node.ToJsonString().Trim('"');
        return short.TryParse(text, NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsed)
            ? parsed
            : null;
    }

    private static string? ExtractMessageName(string reference)
    {
        const string prefix = "#/components/messages/";
        if (!reference.StartsWith(prefix, StringComparison.Ordinal)) return null;

        return reference[prefix.Length..];
    }

    private static void RewriteSchemaReferences(JsonNode? node)
    {
        switch (node)
        {
            case JsonObject obj:
                foreach (var property in obj.ToList())
                {
                    if (property.Key == "$ref" && property.Value is JsonValue value)
                    {
                        var rewritten = AsyncApiReferenceUtilities.RewriteReference(value.GetValue<string>());
                        if (rewritten is not null)
                        {
                            obj[property.Key] = rewritten;
                        }
                    }

                    if ((string.Equals(property.Key, "x-omni-discriminator-mapping", StringComparison.Ordinal) || string.Equals(property.Key, "mapping", StringComparison.Ordinal))
                        && property.Value is JsonObject mapping)
                    {
                        foreach (var mappingEntry in mapping.ToList())
                        {
                            if (mappingEntry.Value is not JsonValue mappingValue) continue;

                            var rewritten = AsyncApiReferenceUtilities.RewriteReference(mappingValue.GetValue<string>());
                            if (rewritten is not null)
                            {
                                mapping[mappingEntry.Key] = rewritten;
                            }
                        }
                    }

                    RewriteSchemaReferences(property.Value);
                }

                break;
            case JsonArray array:
                foreach (var child in array)
                {
                    RewriteSchemaReferences(child);
                }

                break;
        }
    }

    private static void InlineExternalReferences(JsonNode? node, string baseDirectory, IDictionary<string, JsonObject> documentCache)
    {
        switch (node)
        {
            case JsonObject obj:
                if (TryInlineExternalReference(obj, baseDirectory, documentCache))
                {
                    // The object has been replaced with the resolved content; continue walking the new structure.
                }

                foreach (var property in obj.ToList())
                {
                    InlineExternalReferences(property.Value, baseDirectory, documentCache);
                }

                break;
            case JsonArray array:
                foreach (var child in array)
                {
                    InlineExternalReferences(child, baseDirectory, documentCache);
                }

                break;
        }
    }

    private static bool TryInlineExternalReference(JsonObject target, string baseDirectory, IDictionary<string, JsonObject> documentCache)
    {
        if (target["$ref"] is not JsonValue referenceValue)
        {
            return false;
        }

        var reference = referenceValue.GetValue<string>();
        var separatorIndex = reference.IndexOf('#');
        if (!reference.StartsWith("./", StringComparison.Ordinal) || separatorIndex <= 0 || separatorIndex == reference.Length - 1)
        {
            return false;
        }

        var fileName = reference[..separatorIndex];
        var fragment = reference[(separatorIndex + 1)..];

        var source = LoadExternalDocument(baseDirectory, fileName, documentCache);
        if (source is null)
        {
            return false;
        }

        if (FindFragment(source, fragment) is not JsonNode resolved)
        {
            return false;
        }

        if (resolved is not JsonObject resolvedObject)
        {
            return false;
        }

        target.Clear();
        foreach (var property in resolvedObject)
        {
            target[property.Key] = property.Value?.DeepClone();
        }

        return true;
    }

    private static JsonObject? LoadExternalDocument(string baseDirectory, string relativeFileName, IDictionary<string, JsonObject> documentCache)
    {
        var fullPath = Path.GetFullPath(Path.Combine(baseDirectory, relativeFileName));
        if (documentCache.TryGetValue(fullPath, out var cached))
        {
            return cached;
        }

        if (!File.Exists(fullPath)) return null;

        var deserializer = new DeserializerBuilder().IgnoreUnmatchedProperties().Build();
        var yamlText = File.ReadAllText(fullPath);
        var yamlObject = deserializer.Deserialize(new StringReader(yamlText)) ?? new object();
        var jsonText = JsonSerializer.Serialize(yamlObject);
        if (JsonNode.Parse(jsonText)?.AsObject() is not JsonObject root) return null;

        documentCache[fullPath] = root;
        return root;
    }

    private static JsonNode? FindFragment(JsonObject root, string fragment)
    {
        var parts = fragment.Split('/', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
        JsonNode? current = root;

        foreach (var part in parts)
        {
            current = current switch
            {
                JsonObject obj when obj.TryGetPropertyValue(part, out var next) => next,
                JsonArray array when int.TryParse(part, out var index) && index >= 0 && index < array.Count => array[index],
                _ => null
            };

            if (current is null) return null;
        }

        return current;
    }

    private static IReadOnlyDictionary<string, AsyncApiTopicMapping> ExtractTopicMappings(
        IReadOnlyDictionary<string, AsyncApiChannel> channels,
        IReadOnlyDictionary<string, AsyncApiMessage> messages,
        IReadOnlyDictionary<string, AsyncApiSchema> schemas)
    {
        var result = new Dictionary<string, AsyncApiTopicMapping>(StringComparer.Ordinal);
        foreach (var channel in channels.Values)
        {
            var mapping = ExtractTopicMappingForChannel(channel, messages, schemas);
            if (mapping is null) continue;

            result[channel.Name] = mapping;
        }

        return result;
    }

    private static ConsumerIdempotencyRequirement ParseConsumerIdempotency(string? value, string channelName)
    {
        if (string.IsNullOrWhiteSpace(value))
        {
            return ConsumerIdempotencyRequirement.None;
        }

        if (string.Equals(value, "required", StringComparison.OrdinalIgnoreCase))
        {
            return ConsumerIdempotencyRequirement.Required;
        }

        if (string.Equals(value, "optional", StringComparison.OrdinalIgnoreCase))
        {
            return ConsumerIdempotencyRequirement.Optional;
        }

        if (string.Equals(value, "none", StringComparison.OrdinalIgnoreCase))
        {
            return ConsumerIdempotencyRequirement.None;
        }

        throw new InvalidOperationException(
            $"Channel '{channelName}' has invalid x-omni-consumerIdempotency value '{value}'.");
    }

    private static PartitionKeyPolicy ParsePartitionKeyPolicy(JsonObject channelObject, string channelName)
    {
        if (!channelObject.TryGetPropertyValue("x-omni-partitionKey", out var partitionKeyNode))
        {
            return new PartitionKeyPolicy(PartitionKeyPolicyMode.None, null);
        }

        if (partitionKeyNode is not JsonObject partitionKeyObject)
        {
            throw new InvalidOperationException(
                $"Channel '{channelName}' x-omni-partitionKey must be an object.");
        }

        var modeValue = AsyncApiReferenceUtilities.ReadString(partitionKeyObject, "mode");
        if (string.IsNullOrWhiteSpace(modeValue))
        {
            throw new InvalidOperationException(
                $"Channel '{channelName}' x-omni-partitionKey.mode must be set.");
        }

        var property = AsyncApiReferenceUtilities.ReadString(partitionKeyObject, "property");
        var normalizedProperty = string.IsNullOrWhiteSpace(property) ? null : property.Trim();
        return modeValue.Trim().ToLowerInvariant() switch
        {
            "none" => string.IsNullOrWhiteSpace(normalizedProperty)
                ? new PartitionKeyPolicy(PartitionKeyPolicyMode.None, null)
                : throw new InvalidOperationException(
                    $"Channel '{channelName}' x-omni-partitionKey.property is invalid when mode is none."),
            "byproperty" => !string.IsNullOrWhiteSpace(normalizedProperty)
                ? new PartitionKeyPolicy(PartitionKeyPolicyMode.ByProperty, normalizedProperty)
                : throw new InvalidOperationException(
                    $"Channel '{channelName}' x-omni-partitionKey.property must be set when mode is byProperty."),
            _ => throw new InvalidOperationException(
                $"Channel '{channelName}' has invalid x-omni-partitionKey.mode '{modeValue}'.")
        };
    }

    private static AsyncApiTopicMapping? ExtractTopicMappingForChannel(
        AsyncApiChannel channel,
        IReadOnlyDictionary<string, AsyncApiMessage> messages,
        IReadOnlyDictionary<string, AsyncApiSchema> schemas)
    {
        AsyncApiTopicMapping? topicMapping = null;
        var expectedBranches = new HashSet<string>(StringComparer.Ordinal);

        foreach (var messageReference in channel.MessageReferences)
        {
            if (!messages.TryGetValue(messageReference, out var message)) continue;
            if (string.IsNullOrWhiteSpace(message.PayloadSchemaName)) continue;
            if (!schemas.TryGetValue(message.PayloadSchemaName, out var payloadSchema)) continue;

            var mapping = ExtractDiscriminatorMapping(
                payloadSchema,
                schemas,
                channel.TopicName,
                message.PayloadSchemaName);

            if (mapping is null) continue;
            expectedBranches.UnionWith(mapping.Branches);
            if (topicMapping is null)
            {
                topicMapping = new AsyncApiTopicMapping(
                    channel.Name,
                    channel.TopicName,
                    message.PayloadSchemaName!,
                    mapping.DiscriminatorProperty,
                    mapping.SchemaMappings);
                continue;
            }

            if (!string.Equals(topicMapping.DiscriminatorProperty, mapping.DiscriminatorProperty, StringComparison.Ordinal))
            {
                throw new InvalidOperationException($"Topic '{channel.TopicName}' has conflicting discriminator properties between message references.");
            }

            if (!string.Equals(topicMapping.PayloadSchemaName, message.PayloadSchemaName, StringComparison.Ordinal))
            {
                throw new InvalidOperationException($"Topic '{channel.TopicName}' has conflicting payload schema mappings between message references.");
            }

            foreach (var pair in mapping.SchemaMappings)
            {
                if (topicMapping.SchemaMappings.TryGetValue(pair.Key, out var existing) && !string.Equals(existing, pair.Value, StringComparison.Ordinal))
                {
                    throw new InvalidOperationException($"Topic '{channel.TopicName}' has conflicting discriminator mappings for value '{pair.Key}': '{existing}' vs '{pair.Value}'.");
                }

                topicMapping.SchemaMappings[pair.Key] = pair.Value;
            }
        }

        if (topicMapping is not null)
        {
            var missingBranches = expectedBranches
                .Where(branch => !topicMapping.SchemaMappings.Values.Contains(branch, StringComparer.Ordinal))
                .ToList();

            if (missingBranches.Count > 0)
            {
                var missingList = string.Join(", ", missingBranches);
                throw new InvalidOperationException($"Topic '{channel.TopicName}' is missing discriminator mappings for: {missingList}.");
            }
        }

        return topicMapping;
    }

    private static DiscriminatorMapping? ExtractDiscriminatorMapping(
        AsyncApiSchema schema,
        IReadOnlyDictionary<string, AsyncApiSchema> schemas,
        string topicName,
        string payloadSchemaName)
    {
        if (schema.Schema.TryGetPropertyValue("oneOf", out var oneOfNode) is false || oneOfNode is not JsonArray oneOfArray)
            return null;

        var discriminatorName = ResolveDiscriminatorName(schema.Schema) ?? "schemaId";
        var branches = ExtractBranches(oneOfArray);

        if (branches.Count == 0)
        {
            throw new InvalidOperationException($"Schema '{payloadSchemaName}' referenced by topic '{topicName}' declares oneOf without branches.");
        }

        var standardMapping = BuildStandardMapping(schema.Schema, branches, topicName, payloadSchemaName);
        if (standardMapping is not null)
        {
            EnsureCompleteCoverage(branches, standardMapping, topicName, payloadSchemaName);
            return new DiscriminatorMapping(discriminatorName, standardMapping, branches);
        }

        if (schema.Schema.TryGetPropertyValue("x-omni-discriminator-mapping", out var mappingNode) && mappingNode is JsonObject mappingObject)
        {
            var explicitMapping = BuildExplicitMapping(mappingObject, branches, topicName, payloadSchemaName);
            EnsureCompleteCoverage(branches, explicitMapping, topicName, payloadSchemaName);
            return new DiscriminatorMapping(discriminatorName, explicitMapping, branches);
        }

        var inferredMapping = InferMapping(branches, schemas, topicName, payloadSchemaName, discriminatorName);
        EnsureCompleteCoverage(branches, inferredMapping, topicName, payloadSchemaName);
        return new DiscriminatorMapping(discriminatorName, inferredMapping, branches);
    }

    private static Dictionary<string, string> BuildExplicitMapping(
        JsonObject mappingObject,
        IReadOnlyCollection<string> branches,
        string topicName,
        string payloadSchemaName)
    {
        var result = new Dictionary<string, string>(StringComparer.Ordinal);

        foreach (var mapping in mappingObject)
        {
            if (mapping.Value is not JsonValue value) continue;

            var definitionName = AsyncApiReferenceUtilities.ExtractDefinitionName(value.GetValue<string>());
            if (string.IsNullOrWhiteSpace(definitionName))
            {
                throw new InvalidOperationException($"Topic '{topicName}' mapping on schema '{payloadSchemaName}' has an unmappable reference for discriminator value '{mapping.Key}'.");
            }

            if (!branches.Contains(definitionName))
            {
                throw new InvalidOperationException($"Topic '{topicName}' mapping on schema '{payloadSchemaName}' points to '{definitionName}', which is not part of the union branches.");
            }

            result[mapping.Key] = definitionName;
        }

        return result;
    }

    private static Dictionary<string, string>? BuildStandardMapping(
        JsonObject schema,
        IReadOnlyCollection<string> branches,
        string topicName,
        string payloadSchemaName)
    {
        if (!schema.TryGetPropertyValue("discriminator", out var discriminatorNode) || discriminatorNode is not JsonObject discriminatorObj)
            return null;

        if (!discriminatorObj.TryGetPropertyValue("mapping", out var mappingNode) || mappingNode is not JsonObject mappingObject)
            return null;

        return BuildExplicitMapping(mappingObject, branches, topicName, payloadSchemaName);
    }

    private static Dictionary<string, string> InferMapping(
        IReadOnlyCollection<string> branches,
        IReadOnlyDictionary<string, AsyncApiSchema> schemas,
        string topicName,
        string payloadSchemaName,
        string discriminatorProperty)
    {
        var result = new Dictionary<string, string>(StringComparer.Ordinal);

        foreach (var branch in branches)
        {
            if (!schemas.TryGetValue(branch, out var targetSchema))
            {
                throw new InvalidOperationException($"Branch '{branch}' in schema '{payloadSchemaName}' for topic '{topicName}' could not be resolved.");
            }

            var discriminatorValue = TryInferDiscriminatorValue(targetSchema.Schema, discriminatorProperty, schemas);
            if (string.IsNullOrWhiteSpace(discriminatorValue))
            {
                throw new InvalidOperationException($"Discriminator value for '{discriminatorProperty}' could not be inferred for branch '{branch}' in schema '{payloadSchemaName}' for topic '{topicName}'.");
            }

            result[discriminatorValue] = branch;
        }

        return result;
    }

    private static void EnsureCompleteCoverage(
        IReadOnlyCollection<string> branches,
        IReadOnlyDictionary<string, string> mapping,
        string topicName,
        string payloadSchemaName)
    {
        var covered = new HashSet<string>(mapping.Values, StringComparer.Ordinal);
        var missing = branches.Where(branch => !covered.Contains(branch)).ToList();

        if (missing.Count == 0) return;

        var missingList = string.Join(", ", missing);
        throw new InvalidOperationException($"Discriminator mapping for topic '{topicName}' on schema '{payloadSchemaName}' is missing mappings for: {missingList}.");
    }

    private static IReadOnlyCollection<string> ExtractBranches(JsonArray oneOfArray)
    {
        var branches = new List<string>();
        foreach (var node in oneOfArray)
        {
            var reference = AsyncApiReferenceUtilities.ReadString(node, "$ref");
            var name = AsyncApiReferenceUtilities.ExtractDefinitionName(reference);
            if (!string.IsNullOrWhiteSpace(name))
            {
                branches.Add(name);
            }
        }

        return branches;
    }

    private static string? ResolveDiscriminatorName(JsonObject schema)
    {
        if (!schema.TryGetPropertyValue("discriminator", out var discriminator)) return null;

        if (discriminator is JsonValue value)
        {
            return value.GetValue<string>();
        }

        if (discriminator is JsonObject discriminatorObj && discriminatorObj.TryGetPropertyValue("propertyName", out var propertyName) && propertyName is JsonValue propertyNameValue)
        {
            return propertyNameValue.GetValue<string>();
        }

        return null;
    }

    private static string? TryInferDiscriminatorValue(
        JsonObject schema,
        string discriminatorProperty,
        IReadOnlyDictionary<string, AsyncApiSchema> schemas)
    {
        var stack = new Stack<JsonNode?>();
        stack.Push(schema);
        var visitedReferences = new HashSet<string>(StringComparer.Ordinal);

        while (stack.Count > 0)
        {
            var current = stack.Pop();
            if (current is not JsonObject obj) continue;

            if (obj.TryGetPropertyValue("$ref", out var referenceNode) && referenceNode is JsonValue referenceValue)
            {
                var reference = AsyncApiReferenceUtilities.ExtractDefinitionName(referenceValue.GetValue<string>());
                if (!string.IsNullOrWhiteSpace(reference) && visitedReferences.Add(reference) && schemas.TryGetValue(reference, out var referencedSchema))
                {
                    stack.Push(referencedSchema.Schema);
                    continue;
                }
            }

            if (obj.TryGetPropertyValue("properties", out var propertiesNode) && propertiesNode is JsonObject properties)
            {
                if (properties.TryGetPropertyValue(discriminatorProperty, out var discriminatorNode) && discriminatorNode is JsonObject discriminatorObj)
                {
                    if (discriminatorObj.TryGetPropertyValue("const", out var constNode) && constNode is JsonValue constValue)
                    {
                        return constValue.GetValue<string>();
                    }

                    if (discriminatorObj.TryGetPropertyValue("enum", out var enumNode) && enumNode is JsonArray enumArray)
                    {
                        var values = enumArray
                            .OfType<JsonValue>()
                            .Select(value => value.GetValue<string>())
                            .Where(value => !string.IsNullOrWhiteSpace(value))
                            .ToList();

                        if (values.Count == 1)
                        {
                            return values[0];
                        }
                    }
                }
            }

            if (obj.TryGetPropertyValue("allOf", out var allOfNode) && allOfNode is JsonArray allOfArray)
            {
                foreach (var item in allOfArray)
                {
                    stack.Push(item);
                }
            }

            if (obj.TryGetPropertyValue("oneOf", out var oneOfNode) && oneOfNode is JsonArray nestedOneOf)
            {
                foreach (var item in nestedOneOf)
                {
                    stack.Push(item);
                }
            }
        }

        return null;
    }

    private sealed record DiscriminatorMapping(
        string DiscriminatorProperty,
        Dictionary<string, string> SchemaMappings,
        IReadOnlyCollection<string> Branches);
}
