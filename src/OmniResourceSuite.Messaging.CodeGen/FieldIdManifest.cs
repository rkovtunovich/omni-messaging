using System.Linq;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace OmniResourceSuite.Messaging.CodeGen;

public sealed class FieldIdManifest
{
    private const string ProtobufSubtypePrefix = "$protobuf-subtype:";
    private const int FirstProtobufSubtypeFieldNumber = 500;
    private readonly Dictionary<string, Dictionary<string, int>> _fieldIds;
    private readonly HashSet<string> _resolving = new(StringComparer.Ordinal);

    private FieldIdManifest(Dictionary<string, Dictionary<string, int>> fieldIds)
    {
        _fieldIds = fieldIds;
    }

    public bool IsDirty { get; private set; }

    public static FieldIdManifest CreateInMemory()
    {
        return new FieldIdManifest(new Dictionary<string, Dictionary<string, int>>(StringComparer.Ordinal));
    }

    public static async Task<FieldIdManifest> LoadAsync(string path, CancellationToken cancellationToken = default)
    {
        if (!File.Exists(path))
        {
            return new FieldIdManifest(new Dictionary<string, Dictionary<string, int>>(StringComparer.Ordinal));
        }

        await using var stream = File.OpenRead(path);
        var parsed = await JsonSerializer.DeserializeAsync<Dictionary<string, Dictionary<string, int>>>(
            stream,
            new JsonSerializerOptions { PropertyNameCaseInsensitive = true },
            cancellationToken);

        return new FieldIdManifest(parsed ?? new Dictionary<string, Dictionary<string, int>>(StringComparer.Ordinal));
    }

    public async Task PersistAsync(string path, CancellationToken cancellationToken = default)
    {
        if (!IsDirty) return;

        var directory = Path.GetDirectoryName(path);
        if (!string.IsNullOrWhiteSpace(directory))
        {
            Directory.CreateDirectory(directory);
        }

        var targetDirectory = string.IsNullOrWhiteSpace(directory)
            ? Directory.GetCurrentDirectory()
            : directory;
        var tempPath = Path.Combine(targetDirectory, $"{Path.GetFileName(path)}.{Guid.NewGuid():N}.tmp");

        try
        {
            await using (var stream = File.Create(tempPath))
            {
                await JsonSerializer.SerializeAsync(
                    stream,
                    CreateDeterministicSnapshot(),
                    new JsonSerializerOptions { WriteIndented = true },
                    cancellationToken);
            }

            if (File.Exists(path))
            {
                File.Delete(path);
            }

            File.Move(tempPath, path);
            IsDirty = false;
        }
        finally
        {
            if (File.Exists(tempPath))
            {
                try
                {
                    File.Delete(tempPath);
                }
                catch
                {
                    // Swallow cleanup errors to avoid masking the original failure; leaving IsDirty = true on failure.
                }
            }
        }
    }

    public IReadOnlyDictionary<string, int> Resolve(
        string schemaName,
        JsonObject schema,
        IReadOnlyDictionary<string, JsonObject>? schemaCatalog = null)
    {
        var hadEntry = _fieldIds.ContainsKey(schemaName);

        if (!_resolving.Add(schemaName))
        {
            throw new InvalidOperationException($"Detected cyclic schema reference for '{schemaName}'.");
        }

        try
        {
            var manifestEntries = _fieldIds.GetValueOrDefault(schemaName) ?? new Dictionary<string, int>(StringComparer.Ordinal);
            var merged = new Dictionary<string, int>(manifestEntries, StringComparer.Ordinal);

            var inheritedIds = ResolveInheritedFieldIds(schema, schemaCatalog);
            foreach (var pair in inheritedIds)
            {
                if (merged.TryGetValue(pair.Key, out var existing) && existing != pair.Value)
                {
                    merged[pair.Key] = pair.Value;
                    IsDirty = true;
                    continue;
                }

                merged[pair.Key] = pair.Value;
            }

            var extensions = ExtractFieldIdsFromSchema(schema);
            foreach (var pair in extensions)
            {
                if (merged.TryGetValue(pair.Key, out var existing) && existing != pair.Value)
                {
                    throw new InvalidOperationException(
                        $"Schema '{schemaName}' declares conflicting field-id for property '{pair.Key}': {existing} vs {pair.Value}.");
                }

                merged[pair.Key] = pair.Value;
            }

            var declaredProperties = CollectDeclaredProperties(schema, schemaCatalog);
            var normalized = new Dictionary<string, int>(StringComparer.Ordinal);
            var fieldEntries = merged
                .Where(pair => !IsManifestMetadataKey(pair.Key))
                .ToDictionary(pair => pair.Key, pair => pair.Value, StringComparer.Ordinal);
            var reservedIdentifiers = merged
                .Where(pair => IsManifestMetadataKey(pair.Key))
                .Select(pair => pair.Value)
                .ToHashSet();
            var highestAssigned = fieldEntries.Count is 0 ? 0 : fieldEntries.Values.Max();

            // Field-ids intentionally grow monotonically to avoid reusing identifiers from removed
            // properties; this preserves forward/backward compatibility even when the manifest contains
            // gaps. If compaction is required, the manifest must be curated explicitly under governance.
            var nextId = highestAssigned == 0 ? 1 : highestAssigned + 1;
            var usedIdentifiers = new HashSet<int>(reservedIdentifiers);

            foreach (var property in inheritedIds.Keys.OrderBy(value => value, StringComparer.Ordinal))
            {
                var identifier = inheritedIds[property];
                if (!usedIdentifiers.Add(identifier))
                {
                    if (reservedIdentifiers.Contains(identifier))
                        throw CreatePropertySubtypeConflict(schemaName, property, identifier);

                    throw new InvalidOperationException(
                        $"Inherited property '{property}' repeats field-id {identifier} in '{schemaName}'.");
                }

                normalized[property] = identifier;
            }

            var declaredOnly = declaredProperties
                .Where(property => !inheritedIds.ContainsKey(property))
                .OrderBy(value => value, StringComparer.Ordinal);

            foreach (var property in declaredOnly)
            {
                var found = merged.TryGetValue(property, out var assigned);
                var identifier = found
                    ? assigned
                    : nextId++;

                if (!found)
                {
                    IsDirty = true;
                }

                if (!usedIdentifiers.Add(identifier))
                {
                    if (found && reservedIdentifiers.Contains(identifier))
                        throw CreatePropertySubtypeConflict(schemaName, property, identifier);

                    identifier = NextAvailableIdentifier(usedIdentifiers, nextId);
                    nextId = identifier + 1;
                    IsDirty = true;
                    usedIdentifiers.Add(identifier);
                }

                normalized[property] = identifier;
            }

            if (_fieldIds.TryGetValue(schemaName, out var existingEntries)
                && existingEntries.Count(pair => !IsManifestMetadataKey(pair.Key)) != normalized.Count)
            {
                IsDirty = true;
            }

            if (!hadEntry)
            {
                IsDirty = true;
            }

            var persisted = new Dictionary<string, int>(normalized, StringComparer.Ordinal);
            foreach (var metadata in merged.Where(pair => IsManifestMetadataKey(pair.Key)))
                persisted[metadata.Key] = metadata.Value;

            _fieldIds[schemaName] = persisted;
            return normalized;
        }
        finally
        {
            _resolving.Remove(schemaName);
        }
    }

    public int ResolveProtobufSubtypeFieldNumber(string baseSchemaName, string derivedSchemaName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(baseSchemaName);
        ArgumentException.ThrowIfNullOrWhiteSpace(derivedSchemaName);

        var entries = _fieldIds.GetValueOrDefault(baseSchemaName)
            ?? new Dictionary<string, int>(StringComparer.Ordinal);
        var key = $"{ProtobufSubtypePrefix}{derivedSchemaName}";
        if (entries.TryGetValue(key, out var existing))
        {
            ValidateProtobufSubtypeFieldNumber(baseSchemaName, derivedSchemaName, existing);
            var conflicting = entries.FirstOrDefault(pair =>
                !string.Equals(pair.Key, key, StringComparison.Ordinal)
                && pair.Value == existing);
            if (!string.IsNullOrWhiteSpace(conflicting.Key))
                throw new InvalidOperationException(
                    $"Schema '{baseSchemaName}' assigns Protobuf field number {existing} to both " +
                    $"{FormatManifestEntry(conflicting.Key)} and subtype '{derivedSchemaName}'.");

            return existing;
        }

        var used = entries.Values.ToHashSet();
        var candidate = Math.Max(
            FirstProtobufSubtypeFieldNumber,
            entries
                .Where(pair => pair.Key.StartsWith(ProtobufSubtypePrefix, StringComparison.Ordinal))
                .Select(pair => pair.Value)
                .DefaultIfEmpty(FirstProtobufSubtypeFieldNumber - 1)
                .Max() + 1);

        while (used.Contains(candidate))
            candidate++;

        entries[key] = candidate;
        _fieldIds[baseSchemaName] = entries;
        IsDirty = true;
        return candidate;
    }

    private static void ValidateProtobufSubtypeFieldNumber(
        string baseSchemaName,
        string derivedSchemaName,
        int fieldNumber)
    {
        if (fieldNumber < FirstProtobufSubtypeFieldNumber)
            throw new InvalidOperationException(
                $"Schema '{baseSchemaName}' assigns invalid Protobuf subtype field number {fieldNumber} to '{derivedSchemaName}'. " +
                $"Subtype field numbers must be at least {FirstProtobufSubtypeFieldNumber}.");
    }

    private IReadOnlyDictionary<string, IReadOnlyDictionary<string, int>> CreateDeterministicSnapshot() =>
        _fieldIds
            .OrderBy(pair => pair.Key, StringComparer.Ordinal)
            .ToDictionary(
                pair => pair.Key,
                pair => (IReadOnlyDictionary<string, int>)pair.Value
                    .OrderBy(entry => entry.Key, StringComparer.Ordinal)
                    .ToDictionary(entry => entry.Key, entry => entry.Value, StringComparer.Ordinal),
                StringComparer.Ordinal);

    private static bool IsManifestMetadataKey(string name) =>
        name.StartsWith(ProtobufSubtypePrefix, StringComparison.Ordinal);

    private static InvalidOperationException CreatePropertySubtypeConflict(
        string schemaName,
        string propertyName,
        int fieldNumber) =>
        new(
            $"Schema '{schemaName}' assigns Protobuf field number {fieldNumber} to property '{propertyName}' " +
            "and a reserved subtype.");

    private static string FormatManifestEntry(string key) =>
        key.StartsWith(ProtobufSubtypePrefix, StringComparison.Ordinal)
            ? $"subtype '{key[ProtobufSubtypePrefix.Length..]}'"
            : $"property '{key}'";

    private IReadOnlyCollection<string> CollectDeclaredProperties(
        JsonObject schema,
        IReadOnlyDictionary<string, JsonObject>? schemaCatalog)
    {
        var properties = new HashSet<string>(StringComparer.Ordinal);
        var stack = new Stack<JsonNode?>();
        stack.Push(schema);

        while (stack.Count > 0)
        {
            var node = stack.Pop();
            if (node is not JsonObject obj) continue;

            if (obj.TryGetPropertyValue("properties", out var propertiesNode) && propertiesNode is JsonObject propertiesObject)
            {
                foreach (var pair in propertiesObject)
                {
                    properties.Add(pair.Key);
                }
            }

            if (obj.TryGetPropertyValue("allOf", out var allOfNode) && allOfNode is JsonArray allOfArray)
            {
                foreach (var entry in allOfArray)
                {
                    stack.Push(entry);
                }
            }

            if (schemaCatalog is not null && obj.TryGetPropertyValue("$ref", out var referenceNode) && referenceNode is JsonValue reference)
            {
                var referenceName = ExtractReferenceName(reference.GetValue<string>());
                if (!string.IsNullOrWhiteSpace(referenceName) && schemaCatalog.TryGetValue(referenceName!, out var referencedSchema))
                {
                    stack.Push(referencedSchema);
                }
            }
        }

        return properties;
    }

    private static Dictionary<string, int> ExtractFieldIdsFromSchema(JsonObject schema)
    {
        var result = new Dictionary<string, int>(StringComparer.Ordinal);
        var stack = new Stack<JsonObject>();
        stack.Push(schema);

        while (stack.Count > 0)
        {
            var current = stack.Pop();
            if (current.TryGetPropertyValue("properties", out var propertiesNode) && propertiesNode is JsonObject properties)
            {
                foreach (var property in properties)
                {
                    if (property.Value is not JsonObject propertySchema) continue;
                    if (!TryReadFieldId(propertySchema, out var identifier)) continue;

                    if (result.TryGetValue(property.Key, out var existing) && existing != identifier)
                    {
                        throw new InvalidOperationException(
                            $"Property '{property.Key}' declares conflicting x-omni-field-id values: {existing} vs {identifier}.");
                    }

                    result[property.Key] = identifier;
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

        return result;
    }

    private static int NextAvailableIdentifier(ISet<int> usedIdentifiers, int start)
    {
        var candidate = start;
        while (usedIdentifiers.Contains(candidate))
        {
            candidate++;
        }

        return candidate;
    }

    private IReadOnlyDictionary<string, int> ResolveInheritedFieldIds(
        JsonObject schema,
        IReadOnlyDictionary<string, JsonObject>? schemaCatalog)
    {
        if (schemaCatalog is null)
        {
            return new Dictionary<string, int>(StringComparer.Ordinal);
        }

        var inherited = new Dictionary<string, int>(StringComparer.Ordinal);
        foreach (var reference in ExtractReferencedSchemaNames(schema))
        {
            if (!schemaCatalog.TryGetValue(reference, out var referencedSchema))
            {
                continue;
            }

            var resolved = Resolve(reference, referencedSchema, schemaCatalog);
            foreach (var pair in resolved)
            {
                if (inherited.TryGetValue(pair.Key, out var existing) && existing != pair.Value)
                {
                    throw new InvalidOperationException(
                        $"Schema '{reference}' supplies conflicting field-id for property '{pair.Key}': {existing} vs {pair.Value}.");
                }

                inherited[pair.Key] = pair.Value;
            }
        }

        return inherited;
    }

    private static IEnumerable<string> ExtractReferencedSchemaNames(JsonObject schema)
    {
        var stack = new Stack<JsonObject>();
        stack.Push(schema);

        while (stack.Count > 0)
        {
            var current = stack.Pop();

            if (current.TryGetPropertyValue("allOf", out var allOfNode) && allOfNode is JsonArray allOfArray)
            {
                foreach (var entry in allOfArray.OfType<JsonObject>())
                {
                    stack.Push(entry);
                }
            }

            if (!current.TryGetPropertyValue("$ref", out var referenceNode) || referenceNode is not JsonValue referenceValue)
            {
                continue;
            }

            var name = ExtractReferenceName(referenceValue.GetValue<string>());
            if (!string.IsNullOrWhiteSpace(name))
            {
                yield return name!;
            }
        }
    }

    private static string? ExtractReferenceName(string reference)
    {
        const string componentsPrefix = "#/components/schemas/";
        const string definitionsPrefix = "#/definitions/";

        if (reference.StartsWith(componentsPrefix, StringComparison.Ordinal))
        {
            return reference[componentsPrefix.Length..];
        }

        if (reference.StartsWith(definitionsPrefix, StringComparison.Ordinal))
        {
            return reference[definitionsPrefix.Length..];
        }

        return null;
    }

    private static bool TryReadFieldId(JsonObject schema, out int identifier)
    {
        identifier = default;
        if (!schema.TryGetPropertyValue("x-omni-field-id", out var idNode))
        {
            return false;
        }

        if (idNode is JsonValue value && value.TryGetValue<int>(out var parsed))
        {
            identifier = parsed;
            return true;
        }

        return false;
    }
}
