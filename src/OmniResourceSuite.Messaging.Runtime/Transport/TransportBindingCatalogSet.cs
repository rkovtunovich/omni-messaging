using System.Collections.ObjectModel;
using Infrastructure.Messaging.Runtime.Catalogs;

namespace Infrastructure.Messaging.Runtime.Transport;

public sealed class TransportBindingCatalogSet : ITransportBindingCatalog
{
    private const int MaximumDiagnostics = 20;
    private readonly IReadOnlyDictionary<string, TransportBindingDescriptor> bindingsByRoute;
    private readonly IReadOnlyDictionary<BindingKey, TransportBindingDescriptor> bindingsByKey;

    public TransportBindingCatalogSet(
        IEnumerable<ITransportBindingModule> modules,
        IEventRouteCatalog routeCatalog,
        IEnumerable<IEventRouteUsageSource>? routeUsageSources = null)
    {
        ArgumentNullException.ThrowIfNull(modules);
        ArgumentNullException.ThrowIfNull(routeCatalog);

        var diagnostics = new List<string>();
        var requiredRoutes = ResolveRequiredRoutes(routeCatalog, routeUsageSources, diagnostics);
        var byRoute = new Dictionary<string, TransportBindingDescriptor>(StringComparer.OrdinalIgnoreCase);
        var byKey = new Dictionary<BindingKey, TransportBindingDescriptor>();
        var moduleNames = new HashSet<string>(StringComparer.Ordinal);

        foreach (var module in modules.OrderBy(module => module.Name, StringComparer.Ordinal))
        {
            if (string.IsNullOrWhiteSpace(module.Name))
            {
                AddDiagnostic(diagnostics, "A transport binding module has an empty name.");
                continue;
            }

            if (!moduleNames.Add(module.Name))
                AddDiagnostic(diagnostics, $"Transport binding module name '{module.Name}' is registered more than once.");

            foreach (var binding in module.Bindings.OrderBy(binding => binding.LogicalRoute, StringComparer.Ordinal))
                AddBinding(module.Name, binding, routeCatalog, byRoute, byKey, diagnostics);
        }

        foreach (var route in requiredRoutes.Where(route => !byRoute.ContainsKey(route)).Order(StringComparer.Ordinal))
            AddDiagnostic(diagnostics, $"Logical route '{route}' has no transport binding.");

        if (diagnostics is { Count: > 0 })
            throw new TransportBindingCatalogException(diagnostics.AsReadOnly());

        bindingsByRoute = new ReadOnlyDictionary<string, TransportBindingDescriptor>(byRoute);
        bindingsByKey = new ReadOnlyDictionary<BindingKey, TransportBindingDescriptor>(byKey);
    }

    public IReadOnlyCollection<TransportBindingDescriptor> All => [.. bindingsByKey.Values];

    public TransportBindingDescriptor GetForRoute(string logicalRoute)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(logicalRoute);

        return bindingsByRoute.TryGetValue(logicalRoute, out var binding)
            ? binding
            : throw new KeyNotFoundException($"Logical route '{logicalRoute}' has no transport binding.");
    }

    public TransportBindingDescriptor Get(TransportBindingSnapshot snapshot) =>
        TryGet(snapshot, out var binding)
            ? binding
            : throw new KeyNotFoundException(
                $"Transport binding '{snapshot.TransportName}/{snapshot.BindingVersion}' for route '{snapshot.LogicalRoute}' is not registered.");

    public bool TryGet(TransportBindingSnapshot snapshot, out TransportBindingDescriptor binding)
    {
        ArgumentNullException.ThrowIfNull(snapshot);

        return bindingsByKey.TryGetValue(BindingKey.From(snapshot), out binding!);
    }

    private static IReadOnlyCollection<string> ResolveRequiredRoutes(
        IEventRouteCatalog routeCatalog,
        IEnumerable<IEventRouteUsageSource>? routeUsageSources,
        ICollection<string> diagnostics)
    {
        var sources = routeUsageSources?.ToArray();
        if (sources is not { Length: > 0 })
            return [.. routeCatalog.All.Keys];

        var requiredRoutes = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

        foreach (var source in sources)
        {
            foreach (var route in source.Routes ?? [])
            {
                if (string.IsNullOrWhiteSpace(route))
                {
                    AddDiagnostic(diagnostics, "Configured transport route usage contains an empty logical route.");
                    continue;
                }

                if (!routeCatalog.TryGet(route, out _))
                {
                    AddDiagnostic(diagnostics, $"Configured transport route usage references unknown logical route '{route}'.");
                    continue;
                }

                requiredRoutes.Add(route);
            }
        }

        return [.. requiredRoutes];
    }

    private static void AddBinding(
        string moduleName,
        TransportBindingDescriptor binding,
        IEventRouteCatalog routeCatalog,
        IDictionary<string, TransportBindingDescriptor> byRoute,
        IDictionary<BindingKey, TransportBindingDescriptor> byKey,
        ICollection<string> diagnostics)
    {
        if (!ValidateRequiredValues(moduleName, binding, diagnostics))
            return;

        if (!routeCatalog.TryGet(binding.LogicalRoute, out var route))
        {
            AddDiagnostic(
                diagnostics,
                $"Transport binding module '{moduleName}' references unknown logical route '{binding.LogicalRoute}'.");
            return;
        }

        if (binding.IsActive && !byRoute.TryAdd(binding.LogicalRoute, binding))
            AddDiagnostic(diagnostics, $"Logical route '{binding.LogicalRoute}' has more than one active transport binding.");

        if (!byKey.TryAdd(BindingKey.From(binding), binding))
        {
            AddDiagnostic(
                diagnostics,
                $"Transport binding '{binding.TransportName}/{binding.BindingVersion}' for route '{binding.LogicalRoute}' is registered more than once.");
        }

        if (binding.IsActive)
            ValidateCapabilities(route, binding, diagnostics);
    }

    private static bool ValidateRequiredValues(
        string moduleName,
        TransportBindingDescriptor binding,
        ICollection<string> diagnostics)
    {
        var valid = true;

        if (string.IsNullOrWhiteSpace(binding.LogicalRoute))
        {
            AddDiagnostic(diagnostics, $"Transport binding module '{moduleName}' contains an empty logical route.");
            valid = false;
        }

        if (string.IsNullOrWhiteSpace(binding.TransportName))
        {
            AddDiagnostic(diagnostics, $"Transport binding for route '{binding.LogicalRoute}' has an empty transport name.");
            valid = false;
        }

        if (string.IsNullOrWhiteSpace(binding.BindingVersion))
        {
            AddDiagnostic(diagnostics, $"Transport binding for route '{binding.LogicalRoute}' has an empty binding version.");
            valid = false;
        }

        if (string.IsNullOrWhiteSpace(binding.Destination))
        {
            AddDiagnostic(diagnostics, $"Transport binding for route '{binding.LogicalRoute}' has an empty destination.");
            valid = false;
        }

        if (binding.Capabilities.MaximumMessageSizeBytes <= 0)
        {
            AddDiagnostic(diagnostics, $"Transport binding for route '{binding.LogicalRoute}' has an invalid maximum message size.");
            valid = false;
        }

        return valid;
    }

    private static void ValidateCapabilities(
        EventRouteDescriptor route,
        TransportBindingDescriptor binding,
        ICollection<string> diagnostics)
    {
        if (route.TransportRequirements is not { } requirements)
            return;

        var capabilities = binding.Capabilities;
        var missing = requirements.Required & ~capabilities.Supported;
        if (missing is not TransportCapability.None)
        {
            AddDiagnostic(
                diagnostics,
                $"Transport binding '{binding.TransportName}/{binding.BindingVersion}' for route '{route.Route}' is missing required capabilities: {missing}.");
        }

        if (requirements.MaximumMessageSizeBytes > capabilities.MaximumMessageSizeBytes)
        {
            AddDiagnostic(
                diagnostics,
                $"Transport binding '{binding.TransportName}/{binding.BindingVersion}' for route '{route.Route}' supports {capabilities.MaximumMessageSizeBytes} bytes but the route requires {requirements.MaximumMessageSizeBytes} bytes.");
        }

        if (requirements.MinimumReplayWindow is { } replayWindow
            && (capabilities.ReplayWindow is null || capabilities.ReplayWindow < replayWindow))
        {
            AddDiagnostic(
                diagnostics,
                $"Transport binding '{binding.TransportName}/{binding.BindingVersion}' for route '{route.Route}' does not satisfy replay window '{replayWindow}'.");
        }

        if (requirements.MinimumRetention is { } retention
            && (capabilities.Retention is null || capabilities.Retention < retention))
        {
            AddDiagnostic(
                diagnostics,
                $"Transport binding '{binding.TransportName}/{binding.BindingVersion}' for route '{route.Route}' does not satisfy retention '{retention}'.");
        }
    }

    private static void AddDiagnostic(ICollection<string> diagnostics, string diagnostic)
    {
        if (diagnostics.Count < MaximumDiagnostics)
            diagnostics.Add(diagnostic);
    }

    private readonly record struct BindingKey(
        string LogicalRoute,
        string TransportName,
        string BindingVersion,
        string Destination)
    {
        public static BindingKey From(TransportBindingDescriptor binding) => new(
            binding.LogicalRoute.ToUpperInvariant(),
            binding.TransportName.ToUpperInvariant(),
            binding.BindingVersion.ToUpperInvariant(),
            binding.Destination);

        public static BindingKey From(TransportBindingSnapshot binding) => new(
            binding.LogicalRoute.ToUpperInvariant(),
            binding.TransportName.ToUpperInvariant(),
            binding.BindingVersion.ToUpperInvariant(),
            binding.Destination);
    }
}
