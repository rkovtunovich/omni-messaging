using Infrastructure.Messaging.Runtime.Catalogs;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Infrastructure.Messaging.Serialization;

/// <summary>
/// Resolves effective logical route descriptors after applying runtime codec overrides.
/// </summary>
public interface IRouteRuntimePolicy
{
    IReadOnlyDictionary<string, EventRouteDescriptor> All { get; }

    EventRouteDescriptor Get(string route);
}

/// <summary>
/// Builds and validates logical route descriptors from an injected catalog and runtime overrides.
/// </summary>
public sealed class RouteRuntimePolicy : IRouteRuntimePolicy
{
    private readonly IReadOnlyDictionary<string, EventRouteDescriptor> _routes;

    public RouteRuntimePolicy(
        IEventRouteCatalog routeCatalog,
        IOptions<OmniEventsOptions> options,
        ILogger<RouteRuntimePolicy> logger)
    {
        ArgumentNullException.ThrowIfNull(routeCatalog);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(logger);

        var settings = options.Value;
        var routeOverrides = settings.RouteOverrides ?? new Dictionary<string, RouteCodecOptions>(StringComparer.OrdinalIgnoreCase);
        var (routes, errors) = BuildRouteMap(
            routeCatalog.All,
            routeOverrides,
            settings.AllowMigrationWidening,
            settings.AllowNarrowing,
            logger);

        if (errors.Count > 0 && settings.StrictRouteCatalog)
            throw new InvalidOperationException($"OmniEvents route overrides are invalid: {string.Join("; ", errors)}");

        _routes = routes;
    }

    public IReadOnlyDictionary<string, EventRouteDescriptor> All => _routes;

    public EventRouteDescriptor Get(string route)
    {
        if (_routes.TryGetValue(route, out var descriptor))
            return descriptor;

        throw new KeyNotFoundException($"Route '{route}' is not part of the registered event route catalog.");
    }

    private static (IReadOnlyDictionary<string, EventRouteDescriptor> Routes, List<string> Errors) BuildRouteMap(
        IReadOnlyDictionary<string, EventRouteDescriptor> registeredRoutes,
        IReadOnlyDictionary<string, RouteCodecOptions> routeOverrides,
        bool allowMigrationWidening,
        bool allowNarrowing,
        ILogger logger)
    {
        var errors = new List<string>();
        var catalog = new Dictionary<string, EventRouteDescriptor>(registeredRoutes, StringComparer.OrdinalIgnoreCase);
        var merged = new Dictionary<string, EventRouteDescriptor>(catalog, StringComparer.OrdinalIgnoreCase);

        foreach (var (route, overrideConfig) in routeOverrides)
        {
            if (!catalog.TryGetValue(route, out var catalogDescriptor))
            {
                var message = $"Override provided for unknown route '{route}'.";
                errors.Add(message);
                logger.LogWarning("{ValidationError}", message);
                continue;
            }

            if (!TryMerge(catalogDescriptor, overrideConfig, allowMigrationWidening, allowNarrowing, out var descriptor, out var error))
            {
                errors.Add(error!);
                logger.LogWarning("{ValidationError}", error);
                continue;
            }

            merged[route] = descriptor;
            logger.LogInformation("Override applied for logical route {Route}", route);
        }

        return (merged, errors);
    }

    private static bool TryMerge(
        EventRouteDescriptor catalog,
        RouteCodecOptions overrideConfig,
        bool allowMigrationWidening,
        bool allowNarrowing,
        out EventRouteDescriptor descriptor,
        out string? error)
    {
        var catalogAllowed = NormalizeContentTypes(catalog.AllowedContentTypes);
        var overrideAllowed = overrideConfig.AllowedContentTypes is { Count: > 0 }
            ? NormalizeContentTypes(overrideConfig.AllowedContentTypes)
            : null;
        var effectiveAllowed = overrideAllowed ?? catalogAllowed;

        if (overrideAllowed is not null)
        {
            var missingFromOverride = catalogAllowed.Except(overrideAllowed, StringComparer.OrdinalIgnoreCase).ToArray();
            if (missingFromOverride.Length > 0 && !allowNarrowing)
            {
                error = $"Override for route '{catalog.Route}' narrows allowed codecs; missing [{string.Join(", ", missingFromOverride)}] from catalog.";
                descriptor = catalog;
                return false;
            }

            var additionalAllowed = overrideAllowed.Except(catalogAllowed, StringComparer.OrdinalIgnoreCase).ToArray();
            if (additionalAllowed.Length > 0 && !allowMigrationWidening)
            {
                error = $"Override for route '{catalog.Route}' widens allowed codecs without AllowMigrationWidening. Extra [{string.Join(", ", additionalAllowed)}].";
                descriptor = catalog;
                return false;
            }

            effectiveAllowed = allowNarrowing
                ? overrideAllowed
                : overrideAllowed.Union(catalogAllowed, StringComparer.OrdinalIgnoreCase).ToArray();
        }

        var defaultContentType = string.IsNullOrWhiteSpace(overrideConfig.DefaultContentType)
            ? catalog.DefaultContentType
            : EventCodecRegistry.NormalizeContentType(overrideConfig.DefaultContentType).ToLowerInvariant();

        if (!effectiveAllowed.Any(value => value.Equals(defaultContentType, StringComparison.OrdinalIgnoreCase)))
        {
            error =
                $"Override for route '{catalog.Route}' sets default content type '{defaultContentType}' outside allowed set [{string.Join(", ", effectiveAllowed)}].";
            descriptor = catalog;
            return false;
        }

        descriptor = catalog with
        {
            DefaultContentType = defaultContentType,
            AllowedContentTypes = effectiveAllowed
        };

        error = null;
        return true;
    }

    private static string[] NormalizeContentTypes(IReadOnlyCollection<string> contentTypes) =>
        [.. contentTypes
            .Select(value => EventCodecRegistry.NormalizeContentType(value).ToLowerInvariant())
            .OrderBy(value => value, StringComparer.OrdinalIgnoreCase)];
}
