using System.Collections.ObjectModel;

namespace Infrastructure.Messaging.Runtime.Catalogs;

/// <summary>
/// Deterministically composes independently registered event contract modules.
/// </summary>
public sealed class EventContractCatalogSet :
    IEventSchemaCatalog,
    IEventRouteCatalog,
    IEventSecurityPolicyCatalog,
    IEventConsumerPolicyCatalog,
    IEventCodecMetadataCatalog
{
    private const int MaximumDiagnostics = 20;
    private readonly IReadOnlyDictionary<string, EventSchemaDescriptor> _schemas;
    private readonly IReadOnlyDictionary<string, EventRouteDescriptor> _routes;
    private readonly IReadOnlyDictionary<string, string> _routesBySchema;
    private readonly IReadOnlyDictionary<string, EventSecurityPolicyDescriptor> _securityPolicies;
    private readonly IReadOnlyDictionary<string, EventConsumerPolicyDescriptor> _consumerPolicies;
    private readonly IReadOnlyDictionary<Type, ProtobufContractDescriptor> _protobufContracts;

    public EventContractCatalogSet(IEnumerable<IEventContractCatalogModule> modules)
    {
        ArgumentNullException.ThrowIfNull(modules);

        var composition = Compose(modules);
        _schemas = composition.Schemas;
        _routes = composition.Routes;
        _routesBySchema = composition.RoutesBySchema;
        _securityPolicies = composition.SecurityPolicies;
        _consumerPolicies = composition.ConsumerPolicies;
        _protobufContracts = composition.ProtobufContracts;
    }

    IReadOnlyDictionary<string, EventSchemaDescriptor> IEventSchemaCatalog.All => _schemas;

    IReadOnlyDictionary<string, EventRouteDescriptor> IEventRouteCatalog.All => _routes;

    IReadOnlyDictionary<Type, ProtobufContractDescriptor> IEventCodecMetadataCatalog.ProtobufContracts => _protobufContracts;

    EventSchemaDescriptor IEventSchemaCatalog.Get(string schemaId) =>
        _schemas.TryGetValue(schemaId, out var descriptor)
            ? descriptor
            : throw new KeyNotFoundException($"Schema '{schemaId}' is not registered.");

    bool IEventSchemaCatalog.TryGet(string schemaId, out EventSchemaDescriptor descriptor) =>
        _schemas.TryGetValue(schemaId, out descriptor!);

    EventRouteDescriptor IEventRouteCatalog.Get(string route) =>
        _routes.TryGetValue(route, out var descriptor)
            ? descriptor
            : throw new KeyNotFoundException($"Route '{route}' is not registered.");

    bool IEventRouteCatalog.TryGet(string route, out EventRouteDescriptor descriptor) =>
        _routes.TryGetValue(route, out descriptor!);

    bool IEventRouteCatalog.TryGetRouteForSchema(string schemaId, out string route) =>
        _routesBySchema.TryGetValue(schemaId, out route!);

    EventSecurityPolicyDescriptor IEventSecurityPolicyCatalog.Get(string route) =>
        _securityPolicies.TryGetValue(route, out var descriptor)
            ? descriptor
            : throw new KeyNotFoundException($"Security policy for route '{route}' is not registered.");

    bool IEventSecurityPolicyCatalog.TryGet(string route, out EventSecurityPolicyDescriptor descriptor) =>
        _securityPolicies.TryGetValue(route, out descriptor!);

    EventConsumerPolicyDescriptor IEventConsumerPolicyCatalog.Get(string route) =>
        _consumerPolicies.TryGetValue(route, out var descriptor)
            ? descriptor
            : throw new KeyNotFoundException($"Consumer policy for route '{route}' is not registered.");

    bool IEventConsumerPolicyCatalog.TryGet(string route, out EventConsumerPolicyDescriptor descriptor) =>
        _consumerPolicies.TryGetValue(route, out descriptor!);

    private static Composition Compose(IEnumerable<IEventContractCatalogModule> modules)
    {
        var diagnostics = new List<string>();
        var schemas = new Dictionary<string, EventSchemaDescriptor>(StringComparer.OrdinalIgnoreCase);
        var routes = new Dictionary<string, EventRouteDescriptor>(StringComparer.OrdinalIgnoreCase);
        var routesBySchema = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        var securityPolicies = new Dictionary<string, EventSecurityPolicyDescriptor>(StringComparer.OrdinalIgnoreCase);
        var consumerPolicies = new Dictionary<string, EventConsumerPolicyDescriptor>(StringComparer.OrdinalIgnoreCase);
        var protobufContracts = new Dictionary<Type, ProtobufContractDescriptor>();
        var moduleNames = new HashSet<string>(StringComparer.Ordinal);

        foreach (var module in modules.OrderBy(module => module.Name, StringComparer.Ordinal))
        {
            if (string.IsNullOrWhiteSpace(module.Name))
            {
                AddDiagnostic(diagnostics, "A contract module has an empty name.");
                continue;
            }

            if (!moduleNames.Add(module.Name))
                AddDiagnostic(diagnostics, $"Contract module name '{module.Name}' is registered more than once.");

            AddSchemas(module, schemas, diagnostics);
            AddRoutes(module, routes, routesBySchema, diagnostics);
            AddSecurityPolicies(module, securityPolicies, diagnostics);
            AddConsumerPolicies(module, consumerPolicies, diagnostics);
            AddProtobufContracts(module, protobufContracts, diagnostics);
        }

        ValidateReferences(schemas, routes, routesBySchema, securityPolicies, consumerPolicies, diagnostics);

        if (diagnostics.Count > 0)
            throw new EventContractCatalogException(diagnostics.AsReadOnly());

        return new Composition(
            AsReadOnly(schemas),
            AsReadOnly(routes),
            AsReadOnly(routesBySchema),
            AsReadOnly(securityPolicies),
            AsReadOnly(consumerPolicies),
            AsReadOnly(protobufContracts));
    }

    private static void AddSchemas(
        IEventContractCatalogModule module,
        IDictionary<string, EventSchemaDescriptor> schemas,
        ICollection<string> diagnostics)
    {
        foreach (var descriptor in module.Schemas.OrderBy(descriptor => descriptor.SchemaId, StringComparer.Ordinal))
        {
            if (string.IsNullOrWhiteSpace(descriptor.SchemaId))
            {
                AddDiagnostic(diagnostics, $"Module '{module.Name}' contains a schema with an empty identifier.");
                continue;
            }

            var snapshot = descriptor with
            {
                SupportedContentTypes = Array.AsReadOnly([.. descriptor.SupportedContentTypes])
            };

            if (!schemas.TryAdd(descriptor.SchemaId, snapshot))
                AddDiagnostic(diagnostics, $"Schema identifier '{descriptor.SchemaId}' has duplicate ownership in module '{module.Name}'.");
        }
    }

    private static void AddRoutes(
        IEventContractCatalogModule module,
        IDictionary<string, EventRouteDescriptor> routes,
        IDictionary<string, string> routesBySchema,
        ICollection<string> diagnostics)
    {
        foreach (var descriptor in module.Routes.OrderBy(descriptor => descriptor.Route, StringComparer.Ordinal))
        {
            if (string.IsNullOrWhiteSpace(descriptor.Route))
            {
                AddDiagnostic(diagnostics, $"Module '{module.Name}' contains a route with an empty name.");
                continue;
            }

            var snapshot = descriptor with
            {
                AllowedContentTypes = Array.AsReadOnly([.. descriptor.AllowedContentTypes]),
                SchemaIds = Array.AsReadOnly([.. descriptor.SchemaIds])
            };

            if (!routes.TryAdd(descriptor.Route, snapshot))
            {
                AddDiagnostic(diagnostics, $"Logical route '{descriptor.Route}' has duplicate ownership in module '{module.Name}'.");
                continue;
            }

            foreach (var schemaId in snapshot.SchemaIds.Order(StringComparer.Ordinal))
            {
                if (!routesBySchema.TryAdd(schemaId, descriptor.Route))
                    AddDiagnostic(diagnostics, $"Schema '{schemaId}' is assigned to more than one logical route.");
            }
        }
    }

    private static void AddSecurityPolicies(
        IEventContractCatalogModule module,
        IDictionary<string, EventSecurityPolicyDescriptor> policies,
        ICollection<string> diagnostics)
    {
        foreach (var descriptor in module.SecurityPolicies.OrderBy(descriptor => descriptor.Route, StringComparer.Ordinal))
            if (!policies.TryAdd(descriptor.Route, descriptor))
                AddDiagnostic(diagnostics, $"Security policy for route '{descriptor.Route}' conflicts in module '{module.Name}'.");
    }

    private static void AddConsumerPolicies(
        IEventContractCatalogModule module,
        IDictionary<string, EventConsumerPolicyDescriptor> policies,
        ICollection<string> diagnostics)
    {
        foreach (var descriptor in module.ConsumerPolicies.OrderBy(descriptor => descriptor.Route, StringComparer.Ordinal))
            if (!policies.TryAdd(descriptor.Route, descriptor))
                AddDiagnostic(diagnostics, $"Consumer policy for route '{descriptor.Route}' conflicts in module '{module.Name}'.");
    }

    private static void AddProtobufContracts(
        IEventContractCatalogModule module,
        IDictionary<Type, ProtobufContractDescriptor> contracts,
        ICollection<string> diagnostics)
    {
        foreach (var descriptor in module.ProtobufContracts.OrderBy(descriptor => descriptor.ContractType.FullName, StringComparer.Ordinal))
        {
            ValidateProtobufContract(module, descriptor, diagnostics);

            var snapshot = descriptor with
            {
                Subtypes = Array.AsReadOnly([.. descriptor.Subtypes.OrderBy(subtype => subtype.FieldNumber)]),
                MemberDefaults = Array.AsReadOnly([.. descriptor.MemberDefaults.OrderBy(member => member.FieldNumber)])
            };

            if (!contracts.TryAdd(descriptor.ContractType, snapshot))
                AddDiagnostic(diagnostics, $"Protobuf contract type '{descriptor.ContractType.FullName}' has duplicate ownership in module '{module.Name}'.");
        }
    }

    private static void ValidateProtobufContract(
        IEventContractCatalogModule module,
        ProtobufContractDescriptor descriptor,
        ICollection<string> diagnostics)
    {
        var contractName = descriptor.ContractType.FullName ?? descriptor.ContractType.Name;

        foreach (var subtype in descriptor.Subtypes)
        {
            if (subtype.FieldNumber <= 0)
                AddDiagnostic(diagnostics, $"Protobuf contract '{contractName}' in module '{module.Name}' has a non-positive subtype field number.");

            if (subtype.DerivedType == descriptor.ContractType || !descriptor.ContractType.IsAssignableFrom(subtype.DerivedType))
            {
                var derivedName = subtype.DerivedType.FullName ?? subtype.DerivedType.Name;
                AddDiagnostic(
                    diagnostics,
                    $"Protobuf subtype '{derivedName}' is not derived from contract '{contractName}' in module '{module.Name}'.");
            }
        }

        foreach (var duplicate in descriptor.Subtypes
                     .GroupBy(subtype => subtype.FieldNumber)
                     .Where(group => group.Skip(1).Any()))
            AddDiagnostic(
                diagnostics,
                $"Protobuf contract '{contractName}' in module '{module.Name}' assigns subtype field number '{duplicate.Key}' more than once.");

        foreach (var duplicate in descriptor.Subtypes
                     .GroupBy(subtype => subtype.DerivedType)
                     .Where(group => group.Skip(1).Any()))
        {
            var derivedName = duplicate.Key.FullName ?? duplicate.Key.Name;
            AddDiagnostic(
                diagnostics,
                $"Protobuf contract '{contractName}' in module '{module.Name}' registers subtype '{derivedName}' more than once.");
        }

        foreach (var memberDefault in descriptor.MemberDefaults)
            if (memberDefault.FieldNumber <= 0)
                AddDiagnostic(diagnostics, $"Protobuf contract '{contractName}' in module '{module.Name}' has a non-positive member-default field number.");

        foreach (var duplicate in descriptor.MemberDefaults
                     .GroupBy(member => member.FieldNumber)
                     .Where(group => group.Skip(1).Any()))
            AddDiagnostic(
                diagnostics,
                $"Protobuf contract '{contractName}' in module '{module.Name}' assigns member default for field number '{duplicate.Key}' more than once.");
    }

    private static void ValidateReferences(
        IReadOnlyDictionary<string, EventSchemaDescriptor> schemas,
        IReadOnlyDictionary<string, EventRouteDescriptor> routes,
        IReadOnlyDictionary<string, string> routesBySchema,
        IReadOnlyDictionary<string, EventSecurityPolicyDescriptor> securityPolicies,
        IReadOnlyDictionary<string, EventConsumerPolicyDescriptor> consumerPolicies,
        ICollection<string> diagnostics)
    {
        foreach (var schemaId in routesBySchema.Keys.Where(schemaId => !schemas.ContainsKey(schemaId)).Order(StringComparer.Ordinal))
            AddDiagnostic(diagnostics, $"Logical route references unknown schema '{schemaId}'.");

        foreach (var route in securityPolicies.Keys.Where(route => !routes.ContainsKey(route)).Order(StringComparer.Ordinal))
            AddDiagnostic(diagnostics, $"Security policy references unknown route '{route}'.");

        foreach (var route in consumerPolicies.Keys.Where(route => !routes.ContainsKey(route)).Order(StringComparer.Ordinal))
            AddDiagnostic(diagnostics, $"Consumer policy references unknown route '{route}'.");
    }

    private static ReadOnlyDictionary<TKey, TValue> AsReadOnly<TKey, TValue>(Dictionary<TKey, TValue> source)
        where TKey : notnull => new(source);

    private static void AddDiagnostic(ICollection<string> diagnostics, string diagnostic)
    {
        if (diagnostics.Count < MaximumDiagnostics)
            diagnostics.Add(diagnostic);
    }

    private sealed record Composition(
        IReadOnlyDictionary<string, EventSchemaDescriptor> Schemas,
        IReadOnlyDictionary<string, EventRouteDescriptor> Routes,
        IReadOnlyDictionary<string, string> RoutesBySchema,
        IReadOnlyDictionary<string, EventSecurityPolicyDescriptor> SecurityPolicies,
        IReadOnlyDictionary<string, EventConsumerPolicyDescriptor> ConsumerPolicies,
        IReadOnlyDictionary<Type, ProtobufContractDescriptor> ProtobufContracts);
}
