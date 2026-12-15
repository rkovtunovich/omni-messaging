using System.Text.Json.Nodes;

namespace OmniResourceSuite.Messaging.CodeGen;

internal static class IdempotencyKeyContractValidator
{
    private static readonly HashSet<string> SupportedScalarTypes = new(StringComparer.OrdinalIgnoreCase)
    {
        "boolean",
        "integer",
        "number",
        "string"
    };

    private static readonly HashSet<string> UnsupportedStringFormats = new(StringComparer.OrdinalIgnoreCase)
    {
        "base64",
        "binary",
        "byte"
    };

    private static readonly string[] UnionKeywords = ["oneOf", "anyOf"];

    public static void Validate(AsyncApiDocumentModel document)
    {
        ArgumentNullException.ThrowIfNull(document);

        foreach (var channel in document.Channels.Values)
        {
            var idempotencyKey = channel.IdempotencyKey?.Trim();
            if (string.IsNullOrWhiteSpace(idempotencyKey)
                || string.Equals(idempotencyKey, "eventId", StringComparison.OrdinalIgnoreCase))
                continue;

            var propertyPath = idempotencyKey.Split('.', StringSplitOptions.TrimEntries);
            if (propertyPath.Any(string.IsNullOrWhiteSpace))
                throw CreateContractException(channel, idempotencyKey, "the property path contains an empty segment");

            var payloadSchemas = ResolvePayloadSchemas(channel, document, idempotencyKey);
            if (payloadSchemas is [])
                throw CreateContractException(channel, idempotencyKey, "the channel does not expose a payload schema");

            foreach (var payloadSchema in payloadSchemas)
            {
                ValidateRequiredScalarPath(
                    payloadSchema.Schema.Schema,
                    propertyPath,
                    pathIndex: 0,
                    document.Schemas,
                    channel,
                    payloadSchema.MessageName,
                    payloadSchema.Schema.Name,
                    idempotencyKey);
            }
        }
    }

    private static IReadOnlyList<PayloadSchemaContract> ResolvePayloadSchemas(
        AsyncApiChannel channel,
        AsyncApiDocumentModel document,
        string idempotencyKey)
    {
        var resolved = new Dictionary<string, PayloadSchemaContract>(StringComparer.Ordinal);

        foreach (var messageReference in channel.MessageReferences)
        {
            if (!document.Messages.TryGetValue(messageReference, out var message))
                throw CreateContractException(
                    channel,
                    idempotencyKey,
                    $"message '{messageReference}' could not be resolved");

            if (string.IsNullOrWhiteSpace(message.PayloadSchemaName))
                throw CreateContractException(
                    channel,
                    idempotencyKey,
                    $"message '{messageReference}' does not reference a payload schema");

            var payloadSchemaName = message.PayloadSchemaName.Trim();
            var payloadSchemaNames = ResolvePayloadSchemaNames(channel, payloadSchemaName, document);
            foreach (var resolvedSchemaName in payloadSchemaNames)
            {
                if (!document.Schemas.TryGetValue(resolvedSchemaName, out var schema))
                    throw CreateContractException(
                        channel,
                        idempotencyKey,
                        $"message '{messageReference}' references unknown payload schema '{resolvedSchemaName}'");

                resolved[$"{messageReference}:{resolvedSchemaName}"] = new PayloadSchemaContract(messageReference, schema);
            }
        }

        return [.. resolved.Values];
    }

    private static IReadOnlyCollection<string> ResolvePayloadSchemaNames(
        AsyncApiChannel channel,
        string payloadSchemaName,
        AsyncApiDocumentModel document)
    {
        if (!document.TopicMappings.TryGetValue(channel.Name, out var mapping)
            || !string.Equals(mapping.PayloadSchemaName, payloadSchemaName, StringComparison.Ordinal)
            || mapping.SchemaMappings.Count is 0)
            return [payloadSchemaName];

        return [.. mapping.SchemaMappings.Values
            .Select(value => AsyncApiReferenceUtilities.ExtractDefinitionName(value) ?? value)
            .Distinct(StringComparer.Ordinal)];
    }

    private static void ValidateRequiredScalarPath(
        JsonObject schema,
        IReadOnlyList<string> propertyPath,
        int pathIndex,
        IReadOnlyDictionary<string, AsyncApiSchema> schemas,
        AsyncApiChannel channel,
        string messageName,
        string schemaName,
        string idempotencyKey)
    {
        var variants = ExpandSchemaVariants(schema, schemas, new HashSet<string>(StringComparer.Ordinal));
        var propertyName = propertyPath[pathIndex];

        foreach (var variant in variants)
        {
            var propertySchemas = CollectPropertySchemas(variant, propertyName);
            if (propertySchemas is [])
                throw CreateContractException(
                    channel,
                    idempotencyKey,
                    $"message '{messageName}' schema '{schemaName}' does not define property segment '{propertyName}'");

            var requiredProperties = CollectRequiredProperties(variant);
            if (!requiredProperties.Contains(propertyName))
                throw CreateContractException(
                    channel,
                    idempotencyKey,
                    $"message '{messageName}' schema '{schemaName}' property segment '{propertyName}' must be required");

            var propertySchema = CombinePropertySchemas(propertySchemas);
            if (pathIndex == propertyPath.Count - 1)
            {
                ValidateScalarSchema(propertySchema, schemas, channel, messageName, schemaName, idempotencyKey);
                continue;
            }

            ValidateRequiredScalarPath(
                propertySchema,
                propertyPath,
                pathIndex + 1,
                schemas,
                channel,
                messageName,
                schemaName,
                idempotencyKey);
        }
    }

    private static void ValidateScalarSchema(
        JsonObject schema,
        IReadOnlyDictionary<string, AsyncApiSchema> schemas,
        AsyncApiChannel channel,
        string messageName,
        string schemaName,
        string idempotencyKey)
    {
        var variants = ExpandSchemaVariants(schema, schemas, new HashSet<string>(StringComparer.Ordinal));
        string? expectedType = null;

        foreach (var variant in variants)
        {
            if (variant.Any(IsNullable))
                throw CreateContractException(
                    channel,
                    idempotencyKey,
                    $"message '{messageName}' schema '{schemaName}' key property must not be nullable");

            var schemaTypes = variant
                .SelectMany(ReadSchemaTypes)
                .Distinct(StringComparer.OrdinalIgnoreCase)
                .ToArray();

            if (schemaTypes is not [var schemaType]
                || !SupportedScalarTypes.Contains(schemaType))
                throw CreateContractException(
                    channel,
                    idempotencyKey,
                    $"message '{messageName}' schema '{schemaName}' key property must use one supported scalar type");

            if (expectedType is not null
                && !string.Equals(expectedType, schemaType, StringComparison.OrdinalIgnoreCase))
                throw CreateContractException(
                    channel,
                    idempotencyKey,
                    $"message '{messageName}' schema '{schemaName}' key property must use the same scalar type in every schema branch");

            expectedType = schemaType;

            if (string.Equals(schemaType, "string", StringComparison.OrdinalIgnoreCase)
                && variant.Any(UsesUnsupportedStringEncoding))
                throw CreateContractException(
                    channel,
                    idempotencyKey,
                    $"message '{messageName}' schema '{schemaName}' key property uses an unsupported binary string encoding");
        }
    }

    private static IReadOnlyList<IReadOnlyList<JsonObject>> ExpandSchemaVariants(
        JsonObject schema,
        IReadOnlyDictionary<string, AsyncApiSchema> schemas,
        ISet<string> referencePath)
    {
        IReadOnlyList<IReadOnlyList<JsonObject>> variants = [[schema]];

        if (TryReadReference(schema, out var reference))
        {
            var schemaName = AsyncApiReferenceUtilities.ExtractDefinitionName(reference);
            if (string.IsNullOrWhiteSpace(schemaName) || !schemas.TryGetValue(schemaName, out var referencedSchema))
                throw new InvalidOperationException($"Idempotency-key validation could not resolve schema reference '{reference}'.");

            if (!referencePath.Add(schemaName))
                throw new InvalidOperationException($"Idempotency-key validation found a cyclic schema alias at '{schemaName}'.");

            var referencedVariants = ExpandSchemaVariants(referencedSchema.Schema, schemas, referencePath);
            referencePath.Remove(schemaName);
            variants = CombineVariants(variants, referencedVariants);
        }

        if (schema["allOf"] is JsonArray allOf)
        {
            foreach (var component in allOf)
                variants = CombineVariants(variants, ExpandSchemaComponent(component, schemas, referencePath, "allOf"));
        }

        foreach (var unionName in UnionKeywords)
        {
            if (schema[unionName] is not JsonArray union)
                continue;

            var alternatives = union
                .SelectMany(component => ExpandSchemaComponent(component, schemas, referencePath, unionName))
                .ToArray();

            if (alternatives is [])
                throw new InvalidOperationException($"Idempotency-key validation found an empty {unionName} schema.");

            variants = CombineVariants(variants, alternatives);
        }

        return variants;
    }

    private static IReadOnlyList<IReadOnlyList<JsonObject>> ExpandSchemaComponent(
        JsonNode? component,
        IReadOnlyDictionary<string, AsyncApiSchema> schemas,
        ISet<string> referencePath,
        string compositionName)
    {
        if (component is not JsonObject componentSchema)
            throw new InvalidOperationException($"Idempotency-key validation requires {compositionName} entries to be schema objects.");

        return ExpandSchemaVariants(componentSchema, schemas, referencePath);
    }

    private static IReadOnlyList<IReadOnlyList<JsonObject>> CombineVariants(
        IReadOnlyList<IReadOnlyList<JsonObject>> left,
        IReadOnlyList<IReadOnlyList<JsonObject>> right)
    {
        var combined = new List<IReadOnlyList<JsonObject>>(left.Count * right.Count);

        foreach (var leftVariant in left)
        {
            foreach (var rightVariant in right)
                combined.Add([.. leftVariant, .. rightVariant]);
        }

        return combined;
    }

    private static IReadOnlyList<JsonObject> CollectPropertySchemas(
        IReadOnlyList<JsonObject> schemaComponents,
        string propertyName)
    {
        var properties = new List<JsonObject>();

        foreach (var component in schemaComponents)
        {
            if (component["properties"] is not JsonObject componentProperties
                || !componentProperties.TryGetPropertyValue(propertyName, out var propertyNode))
                continue;

            if (propertyNode is not JsonObject propertySchema)
                throw new InvalidOperationException($"Idempotency-key property '{propertyName}' must be represented by a schema object.");

            properties.Add(propertySchema);
        }

        return properties;
    }

    private static HashSet<string> CollectRequiredProperties(IReadOnlyList<JsonObject> schemaComponents)
    {
        var required = new HashSet<string>(StringComparer.Ordinal);

        foreach (var component in schemaComponents)
        {
            if (component["required"] is not JsonArray requiredProperties)
                continue;

            foreach (var requiredProperty in requiredProperties.OfType<JsonValue>())
            {
                if (requiredProperty.TryGetValue<string>(out var propertyName))
                    required.Add(propertyName);
            }
        }

        return required;
    }

    private static JsonObject CombinePropertySchemas(IReadOnlyList<JsonObject> propertySchemas)
    {
        if (propertySchemas is [var singleSchema])
            return singleSchema;

        var allOf = new JsonArray();
        foreach (var propertySchema in propertySchemas)
            allOf.Add(propertySchema.DeepClone());

        return new JsonObject { ["allOf"] = allOf };
    }

    private static IEnumerable<string> ReadSchemaTypes(JsonObject schema)
    {
        if (schema["type"] is JsonValue scalarType
            && scalarType.TryGetValue<string>(out var typeName))
        {
            yield return typeName;
            yield break;
        }

        if (schema["type"] is not JsonArray unionTypes)
            yield break;

        foreach (var unionType in unionTypes.OfType<JsonValue>())
        {
            if (unionType.TryGetValue<string>(out var unionTypeName))
                yield return unionTypeName;
        }
    }

    private static bool IsNullable(JsonObject schema)
    {
        if (schema["nullable"] is JsonValue nullable
            && nullable.TryGetValue<bool>(out var isNullable)
            && isNullable)
            return true;

        return ReadSchemaTypes(schema).Contains("null", StringComparer.OrdinalIgnoreCase);
    }

    private static bool UsesUnsupportedStringEncoding(JsonObject schema)
    {
        if (TryReadString(schema, "format", out var format)
            && UnsupportedStringFormats.Contains(format))
            return true;

        return TryReadString(schema, "contentEncoding", out var contentEncoding)
            && string.Equals(contentEncoding, "base64", StringComparison.OrdinalIgnoreCase);
    }

    private static bool TryReadReference(JsonObject schema, out string reference)
        => TryReadString(schema, "$ref", out reference);

    private static bool TryReadString(JsonObject schema, string propertyName, out string value)
    {
        value = string.Empty;
        if (schema[propertyName] is not JsonValue jsonValue
            || !jsonValue.TryGetValue<string>(out var resolvedValue)
            || resolvedValue is null)
            return false;

        value = resolvedValue;
        return true;
    }

    private static InvalidOperationException CreateContractException(
        AsyncApiChannel channel,
        string idempotencyKey,
        string detail)
        => new(
            $"Channel '{channel.Name}' x-omni-idempotency-key '{idempotencyKey}' is invalid: {detail}.");

    private sealed record PayloadSchemaContract(string MessageName, AsyncApiSchema Schema);
}
