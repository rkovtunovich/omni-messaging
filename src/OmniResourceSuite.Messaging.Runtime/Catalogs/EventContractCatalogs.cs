namespace Infrastructure.Messaging.Runtime.Catalogs;

/// <summary>
/// Provides schema metadata required by serialization runtime paths.
/// </summary>
public interface IEventSchemaCatalog
{
    IReadOnlyDictionary<string, EventSchemaDescriptor> All { get; }

    EventSchemaDescriptor Get(string schemaId);

    bool TryGet(string schemaId, out EventSchemaDescriptor descriptor);
}

/// <summary>
/// Resolves logical routes independently of physical transport destinations.
/// </summary>
public interface IEventRouteCatalog
{
    IReadOnlyDictionary<string, EventRouteDescriptor> All { get; }

    EventRouteDescriptor Get(string route);

    bool TryGet(string route, out EventRouteDescriptor descriptor);

    bool TryGetRouteForSchema(string schemaId, out string route);
}

/// <summary>
/// Provides the security policy owned by each logical route.
/// </summary>
public interface IEventSecurityPolicyCatalog
{
    EventSecurityPolicyDescriptor Get(string route);

    bool TryGet(string route, out EventSecurityPolicyDescriptor descriptor);
}

/// <summary>
/// Provides consumer policy owned by each logical route.
/// </summary>
public interface IEventConsumerPolicyCatalog
{
    EventConsumerPolicyDescriptor Get(string route);

    bool TryGet(string route, out EventConsumerPolicyDescriptor descriptor);
}

/// <summary>
/// Provides generated format metadata required to construct codec type models.
/// </summary>
public interface IEventCodecMetadataCatalog
{
    IReadOnlyDictionary<Type, ProtobufContractDescriptor> ProtobufContracts { get; }
}

/// <summary>
/// Contributes one independently owned set of immutable event contract metadata.
/// </summary>
public interface IEventContractCatalogModule
{
    string Name { get; }

    IReadOnlyCollection<EventSchemaDescriptor> Schemas { get; }

    IReadOnlyCollection<EventRouteDescriptor> Routes { get; }

    IReadOnlyCollection<EventSecurityPolicyDescriptor> SecurityPolicies { get; }

    IReadOnlyCollection<EventConsumerPolicyDescriptor> ConsumerPolicies { get; }

    IReadOnlyCollection<ProtobufContractDescriptor> ProtobufContracts => [];
}
