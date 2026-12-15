using System.Reflection;
using Infrastructure.Messaging.Runtime.Catalogs;
using Microsoft.Extensions.Options;

namespace Infrastructure.Messaging.Serialization;

/// <summary>
/// Validates OmniEvents options against injected logical route and contract policy.
/// </summary>
public sealed class OmniEventsOptionsValidator : IValidateOptions<OmniEventsOptions>
{
    private readonly IEventSchemaCatalog _schemaCatalog;
    private readonly IEventRouteCatalog _routeCatalog;
    private readonly IEventConsumerPolicyCatalog _consumerPolicyCatalog;
    private readonly IReadOnlySet<string>? _configuredRoutesInUse;

    public OmniEventsOptionsValidator(
        IEventSchemaCatalog schemaCatalog,
        IEventRouteCatalog routeCatalog,
        IEventConsumerPolicyCatalog consumerPolicyCatalog,
        IEnumerable<IEventRouteUsageSource>? routeUsageSources = null)
    {
        _schemaCatalog = schemaCatalog;
        _routeCatalog = routeCatalog;
        _consumerPolicyCatalog = consumerPolicyCatalog;
        var sources = routeUsageSources?.ToArray();
        _configuredRoutesInUse = sources is not { Length: > 0 }
            ? null
            : sources
                .SelectMany(source => source.Routes)
                .ToHashSet(StringComparer.OrdinalIgnoreCase);
    }

    public ValidateOptionsResult Validate(string? name, OmniEventsOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        var errors = new List<string>();
        var partitioning = options.Ordering ?? new Dictionary<string, RouteOrderingOptions>(StringComparer.OrdinalIgnoreCase);

        foreach (var (route, routeOptions) in partitioning)
        {
            if (!_routeCatalog.TryGet(route, out _))
                errors.Add($"OmniEvents:Ordering contains unknown route '{route}'.");

            if (routeOptions is null)
            {
                errors.Add($"OmniEvents:Ordering:{route} configuration is null.");
                continue;
            }

            var routeRulePath = $"OmniEvents:Ordering:{route}:Rule";
            ValidateRule(routeRulePath, routeOptions.Rule, errors);

            var schemaOverrides = routeOptions.SchemaOverrides
                ?? new Dictionary<string, OrderingKeyRuleOptions>(StringComparer.OrdinalIgnoreCase);
            var overriddenSchemaIds = schemaOverrides.Keys.ToHashSet(StringComparer.OrdinalIgnoreCase);
            var routeSchemaIds = _routeCatalog.TryGet(route, out var routeDescriptor)
                ? routeDescriptor.SchemaIds
                : [];
            var routeRuleSchemaIds = routeSchemaIds
                .Where(schemaId => !overriddenSchemaIds.Contains(schemaId))
                .ToArray();

            ValidateRulePropertyPaths(routeRulePath, routeOptions.Rule, routeRuleSchemaIds, errors);

            foreach (var (schemaId, schemaRule) in schemaOverrides)
            {
                var path = $"OmniEvents:Ordering:{route}:SchemaOverrides:{schemaId}";

                if (!_schemaCatalog.TryGet(schemaId, out _))
                {
                    errors.Add($"{path} contains unknown schema id '{schemaId}'.");
                    ValidateRule(path, schemaRule, errors);
                    continue;
                }

                if (_routeCatalog.TryGetRouteForSchema(schemaId, out var mappedRoute)
                    && !mappedRoute.Equals(route, StringComparison.OrdinalIgnoreCase))
                {
                    errors.Add($"{path} maps to route '{mappedRoute}', not '{route}'.");
                    ValidateRule(path, schemaRule, errors);
                    continue;
                }

                ValidateRule(path, schemaRule, errors);
                ValidateRulePropertyPaths(path, schemaRule, [schemaId], errors);
            }
        }

        if (options.StrictRouteCatalog)
            ValidateCatalogOrderingPolicies(partitioning, _configuredRoutesInUse, errors);

        return errors.Count is 0
            ? ValidateOptionsResult.Success
            : ValidateOptionsResult.Fail(errors);
    }

    private void ValidateCatalogOrderingPolicies(
        IReadOnlyDictionary<string, RouteOrderingOptions> partitioning,
        IReadOnlySet<string>? configuredRoutesInUse,
        ICollection<string> errors)
    {
        foreach (var route in _routeCatalog.All.Keys)
        {
            if (configuredRoutesInUse is not null && !configuredRoutesInUse.Contains(route))
                continue;

            _consumerPolicyCatalog.TryGet(route, out var policy);
            var expectedOrderingKeyPath = policy?.OrderingKeyPath;

            if (!partitioning.TryGetValue(route, out var configuredRoute) || configuredRoute is null)
            {
                if (!string.IsNullOrWhiteSpace(expectedOrderingKeyPath))
                    errors.Add($"OmniEvents:Ordering must declare '{route}' to satisfy its registered ordering-key policy.");

                continue;
            }

            ValidateRuleMatchesCatalog(
                $"OmniEvents:Ordering:{route}:Rule",
                expectedOrderingKeyPath,
                configuredRoute.Rule,
                errors);

            var schemaOverrides = configuredRoute.SchemaOverrides
                ?? new Dictionary<string, OrderingKeyRuleOptions>(StringComparer.OrdinalIgnoreCase);

            foreach (var (schemaId, schemaRule) in schemaOverrides)
            {
                ValidateRuleMatchesCatalog(
                    $"OmniEvents:Ordering:{route}:SchemaOverrides:{schemaId}",
                    expectedOrderingKeyPath,
                    schemaRule,
                    errors);
            }
        }
    }

    private static void ValidateRuleMatchesCatalog(
        string path,
        string? expectedOrderingKeyPath,
        OrderingKeyRuleOptions? configuredRule,
        ICollection<string> errors)
    {
        if (configuredRule is null)
            return;

        if (string.IsNullOrWhiteSpace(expectedOrderingKeyPath))
        {
            if (configuredRule.Mode != OrderingKeyMode.None)
                errors.Add($"{path} must use Mode=None to match the registered ordering-key policy.");

            return;
        }

        if (configuredRule.Mode != OrderingKeyMode.ByProperty)
        {
            errors.Add($"{path}.Mode must be ByProperty to match the registered ordering-key policy.");
            return;
        }

        if (!string.Equals(configuredRule.Property, expectedOrderingKeyPath, StringComparison.OrdinalIgnoreCase))
            errors.Add($"{path}.Property must be '{expectedOrderingKeyPath}' to match the registered ordering-key policy.");
    }

    private void ValidateRulePropertyPaths(
        string path,
        OrderingKeyRuleOptions? rule,
        IReadOnlyCollection<string> schemaIds,
        ICollection<string> errors)
    {
        if (rule is null || schemaIds.Count is 0)
            return;

        switch (rule.Mode)
        {
            case OrderingKeyMode.ByProperty:
                ValidatePropertyPath(path, rule.Property, schemaIds, errors);
                return;
            case OrderingKeyMode.Composite:
                foreach (var property in rule.Properties ?? [])
                    ValidatePropertyPath(path, property, schemaIds, errors);

                return;
            default:
                return;
        }
    }

    private void ValidatePropertyPath(
        string path,
        string? propertyPath,
        IReadOnlyCollection<string> schemaIds,
        ICollection<string> errors)
    {
        if (string.IsNullOrWhiteSpace(propertyPath))
            return;

        foreach (var schemaId in schemaIds)
        {
            if (!_schemaCatalog.TryGet(schemaId, out var schema))
            {
                errors.Add($"{path} cannot resolve CLR type for schema id '{schemaId}'.");
                continue;
            }

            if (!TryResolvePropertyPath(schema.ClrType, propertyPath))
                errors.Add($"{path} property path '{propertyPath}' is not available on schema '{schemaId}'.");
        }
    }

    private static bool TryResolvePropertyPath(Type sourceType, string propertyPath)
    {
        var members = propertyPath.Split('.', StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries);
        if (members.Length is 0)
            return false;

        var currentType = sourceType;

        foreach (var member in members)
        {
            var property = currentType.GetProperty(
                member,
                BindingFlags.Public | BindingFlags.Instance | BindingFlags.IgnoreCase);
            if (property is null)
                return false;

            currentType = property.PropertyType;
        }

        return true;
    }

    private static void ValidateRule(string path, OrderingKeyRuleOptions? rule, ICollection<string> errors)
    {
        if (rule is null)
        {
            errors.Add($"{path} configuration is null.");
            return;
        }

        switch (rule.Mode)
        {
            case OrderingKeyMode.None:
                return;
            case OrderingKeyMode.ByProperty:
                if (string.IsNullOrWhiteSpace(rule.Property))
                    errors.Add($"{path} requires Property when Mode is ByProperty.");

                return;
            case OrderingKeyMode.Composite:
                var properties = rule.Properties ?? [];

                if (properties.Count is 0)
                {
                    errors.Add($"{path} requires at least one value in Properties when Mode is Composite.");
                    return;
                }

                if (properties.Any(string.IsNullOrWhiteSpace))
                    errors.Add($"{path} cannot contain empty entries in Properties.");

                return;
            default:
                errors.Add($"{path} has unsupported mode value '{rule.Mode}'.");
                return;
        }
    }
}
