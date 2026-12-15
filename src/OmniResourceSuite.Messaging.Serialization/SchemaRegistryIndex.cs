using Infrastructure.Messaging.Runtime.Catalogs;
using Microsoft.Extensions.Logging;

namespace Infrastructure.Messaging.Serialization;

/// <summary>
/// Compatibility view over the injected event schema catalog.
/// </summary>
public interface ISchemaRegistryIndex
{
    IReadOnlyDictionary<string, EventSchemaDescriptor> All { get; }

    EventSchemaDescriptor Get(string schemaId);
}

/// <summary>
/// Adapts the stable event schema catalog to the legacy schema-index API.
/// </summary>
public sealed class SchemaRegistryIndex(
    IEventSchemaCatalog schemaCatalog,
    ILogger<SchemaRegistryIndex> logger) : ISchemaRegistryIndex
{
    public IReadOnlyDictionary<string, EventSchemaDescriptor> All => schemaCatalog.All;

    public EventSchemaDescriptor Get(string schemaId)
    {
        if (schemaCatalog.TryGet(schemaId, out var descriptor))
            return descriptor;

        logger.LogError("Schema '{SchemaId}' is not registered in the event schema catalog.", schemaId);
        throw new KeyNotFoundException($"Schema '{schemaId}' is not registered in the event schema catalog.");
    }
}
