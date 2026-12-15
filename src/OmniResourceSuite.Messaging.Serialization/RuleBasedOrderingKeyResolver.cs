using System.Collections.Concurrent;
using System.Globalization;
using System.Reflection;
using System.Text.Json;
using Infrastructure.Messaging.Abstraction;
using Infrastructure.Messaging.Runtime.Catalogs;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Infrastructure.Messaging.Serialization;

/// <summary>
/// Resolves transport-neutral ordering keys from configured logical-route rules.
/// </summary>
public sealed class RuleBasedOrderingKeyResolver : IOrderingKeyResolver
{
    private static readonly ConcurrentDictionary<(Type Type, string PropertyPath), Func<object, object?>> AccessorCache = new();

    private readonly IEventCodecRegistry _codecRegistry;
    private readonly ILogger<RuleBasedOrderingKeyResolver> _logger;
    private readonly IReadOnlyDictionary<string, RouteOrderingOptions> _ordering;
    private readonly JsonSerializerOptions _serializerOptions;
    private readonly IEventSchemaCatalog _schemaCatalog;

    public RuleBasedOrderingKeyResolver(
        IOptions<OmniEventsOptions> options,
        ILogger<RuleBasedOrderingKeyResolver> logger,
        IEventCodecRegistry codecRegistry,
        IEventSchemaCatalog schemaCatalog,
        IOptions<JsonSerializerOptions>? serializerOptions = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(logger);
        ArgumentNullException.ThrowIfNull(codecRegistry);
        ArgumentNullException.ThrowIfNull(schemaCatalog);

        _codecRegistry = codecRegistry;
        _logger = logger;
        _ordering = options.Value.Ordering
            ?? new Dictionary<string, RouteOrderingOptions>(StringComparer.OrdinalIgnoreCase);
        _schemaCatalog = schemaCatalog;
        _serializerOptions = serializerOptions?.Value ?? new JsonSerializerOptions();
    }

    public string? TryResolve(EventOrderingContext context)
    {
        ArgumentNullException.ThrowIfNull(context);

        if (!_ordering.TryGetValue(context.LogicalRoute, out var routeOptions))
            return null;

        var rule = ResolveRule(context.ContractId, routeOptions);
        if (rule is null || rule.Mode is OrderingKeyMode.None)
            return null;

        return rule.Mode switch
        {
            OrderingKeyMode.ByProperty => ResolveByProperty(rule, context),
            OrderingKeyMode.Composite => ResolveComposite(rule, context),
            _ => null
        };
    }

    private static OrderingKeyRuleOptions? ResolveRule(string schemaId, RouteOrderingOptions routeOptions)
    {
        var schemaOverrides = routeOptions.SchemaOverrides
            ?? new Dictionary<string, OrderingKeyRuleOptions>(StringComparer.OrdinalIgnoreCase);

        if (schemaOverrides.TryGetValue(schemaId, out var overrideRule))
            return overrideRule;

        return routeOptions.Rule;
    }

    private string? ResolveByProperty(OrderingKeyRuleOptions rule, EventOrderingContext context)
    {
        if (string.IsNullOrWhiteSpace(rule.Property))
            return null;

        var payloadState = new PayloadDecodeState();
        return ResolvePropertyValue(context, rule.Property, ref payloadState);
    }

    private string? ResolveComposite(OrderingKeyRuleOptions rule, EventOrderingContext context)
    {
        if (rule.Properties.Count == 0)
            return null;

        var parts = new string[rule.Properties.Count];
        var payloadState = new PayloadDecodeState();

        for (var index = 0; index < rule.Properties.Count; index++)
        {
            var value = ResolvePropertyValue(context, rule.Properties[index], ref payloadState);
            if (string.IsNullOrWhiteSpace(value))
                return null;

            parts[index] = value;
        }

        return string.Join('|', parts);
    }

    private string? ResolvePropertyValue(
        EventOrderingContext context,
        string propertyPath,
        ref PayloadDecodeState payloadState)
    {
        var value = TryReadProperty(context.Event, propertyPath);
        if (!string.IsNullOrWhiteSpace(value))
            return value;

        if (!ReferenceEquals(context.Message, context.Event))
        {
            value = TryReadProperty(context.Message, propertyPath);
            if (!string.IsNullOrWhiteSpace(value))
                return value;
        }

        return TryReadPropertyFromOutboundPayload(context, propertyPath, ref payloadState);
    }

    private string? TryReadPropertyFromOutboundPayload(
        EventOrderingContext context,
        string propertyPath,
        ref PayloadDecodeState payloadState)
    {
        if (!payloadState.DecodeAttempted)
        {
            payloadState = payloadState with
            {
                DecodeAttempted = true,
                DecodedPayload = DecodeOutboundPayload(context)
            };
        }

        if (payloadState.DecodedPayload is null)
            return null;

        return TryReadProperty(payloadState.DecodedPayload, propertyPath);
    }

    private object? DecodeOutboundPayload(EventOrderingContext context)
    {
        if (!_codecRegistry.TryResolve(context.Message.ContentType, out var codec) || codec is null)
            return null;

        try
        {
            var schemaDescriptor = _schemaCatalog.Get(context.ContractId);
            return codec.Decode(context.Message.Payload, schemaDescriptor.ClrType, _serializerOptions);
        }
        catch (Exception exception)
        {
            _logger.LogDebug(
                exception,
                "Unable to resolve ordering key from outbound payload for contract {ContractId}.",
                context.ContractId);
            return null;
        }
    }

    private string? TryReadProperty(object source, string propertyPath)
    {
        if (string.IsNullOrWhiteSpace(propertyPath))
            return null;

        var accessor = AccessorCache.GetOrAdd((source.GetType(), propertyPath), static key => BuildAccessor(key.Type, key.PropertyPath));
        var value = accessor(source);
        if (value is null)
            return null;

        return value switch
        {
            string text when string.IsNullOrWhiteSpace(text) => null,
            string text => text,
            Guid guid when guid == Guid.Empty => null,
            Guid guid => guid.ToString("D"),
            DateTime dateTime => dateTime.ToString("O", CultureInfo.InvariantCulture),
            DateTimeOffset dateTimeOffset => dateTimeOffset.ToString("O", CultureInfo.InvariantCulture),
            IFormattable formattable => formattable.ToString(null, CultureInfo.InvariantCulture),
            _ => value.ToString()
        };
    }

    private sealed record PayloadDecodeState(bool DecodeAttempted = false, object? DecodedPayload = null);

    private static Func<object, object?> BuildAccessor(Type sourceType, string propertyPath)
    {
        var members = propertyPath.Split('.', StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries);
        if (members.Length == 0)
            return _ => null;

        var properties = new PropertyInfo[members.Length];
        var currentType = sourceType;

        for (var index = 0; index < members.Length; index++)
        {
            var property = currentType.GetProperty(
                members[index],
                BindingFlags.Public | BindingFlags.Instance | BindingFlags.IgnoreCase);
            if (property is null)
                return _ => null;

            properties[index] = property;
            currentType = property.PropertyType;
        }

        return source =>
        {
            object? current = source;

            foreach (var property in properties)
            {
                if (current is null)
                    return null;

                current = property.GetValue(current);
            }

            return current;
        };
    }
}
