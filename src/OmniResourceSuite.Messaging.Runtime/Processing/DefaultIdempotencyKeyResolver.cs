using System.Collections.Concurrent;
using System.Globalization;
using System.Reflection;
using System.Text.Json.Serialization;
using Contracts.Events;
using Contracts.Events.Generated;
using Infrastructure.Messaging.Runtime.Catalogs;
using Infrastructure.Messaging.Runtime.Envelopes;

namespace Infrastructure.Messaging.Runtime.Processing;

/// <summary>
/// Default resolver that honors logical-route idempotency-key metadata, then falls back to event identifiers.
/// </summary>
public sealed class DefaultIdempotencyKeyResolver(
    IEventRouteCatalog routeCatalog,
    IEventConsumerPolicyCatalog consumerPolicyCatalog,
    EventEnvelopeProfile envelopeProfile) : IIdempotencyKeyResolver
{
    private static readonly ConcurrentDictionary<(Type Type, string PropertyPath), Func<object, object?>> AccessorCache = new();

    /// <summary>
    /// Header name used to carry event identifiers.
    /// </summary>
    public const string EventIdHeaderName = OmniHeaders.EventId;

    /// <summary>
    /// Header name used to mark operator-approved replay records.
    /// </summary>
    public const string ReplayedHeaderName = OmniHeaders.Replayed;

    /// <summary>
    /// Header name used to carry a stable replay identifier.
    /// </summary>
    public const string ReplayIdHeaderName = OmniHeaders.ReplayId;

    /// <inheritdoc />
    public IdempotencyToken? TryResolve(
        string consumerName,
        string logicalRoute,
        IReadOnlyDictionary<string, string?> headers,
        object? decodedEvent)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(consumerName);
        ArgumentException.ThrowIfNullOrWhiteSpace(logicalRoute);
        ArgumentNullException.ThrowIfNull(headers);

        if (decodedEvent is null
            && (!headers.TryGetValue(envelopeProfile.Headers.SchemaId, out var headerSchemaId)
                || string.IsNullOrWhiteSpace(headerSchemaId)))
            return null;

        var configuredKey = ResolveConfiguredIdempotencyKey(headers, decodedEvent);
        if (configuredKey is not null && !IsEventIdKey(configuredKey))
        {
            if (decodedEvent is null)
                return null;

            var keyValue = TryReadProperty(decodedEvent, configuredKey, logicalRoute);
            if (string.IsNullOrWhiteSpace(keyValue))
                throw new IdempotencyKeyResolutionException(logicalRoute, configuredKey, decodedEvent.GetType());

            var (schemaId, schemaVersion) = GetSchemaMetadata(headers, decodedEvent);
            return CreateBusinessKeyToken(
                consumerName,
                keyValue,
                headers,
                logicalRoute,
                schemaId,
                schemaVersion);
        }

        if (TryResolveHeaderEventId(headers, out var headerEventId))
        {
            var (schemaId, schemaVersion) = GetSchemaMetadata(headers, decodedEvent);
            return CreateEventIdToken(
                consumerName,
                headerEventId,
                headers,
                logicalRoute,
                schemaId,
                schemaVersion);
        }

        if (decodedEvent is IEvent @event)
            return CreateEventIdToken(
                consumerName,
                @event.EventId,
                headers,
                logicalRoute,
                @event.SchemaId,
                @event.Version);

        return null;
    }

    private bool TryResolveHeaderEventId(IReadOnlyDictionary<string, string?> headers, out Guid eventId)
    {
        eventId = Guid.Empty;
        if (!headers.TryGetValue(envelopeProfile.Headers.EventId, out var headerValue))
            return false;

        return Guid.TryParse(headerValue, out eventId);
    }

    private string? ResolveConfiguredIdempotencyKey(
        IReadOnlyDictionary<string, string?> headers,
        object? decodedEvent)
    {
        headers.TryGetValue(envelopeProfile.Headers.SchemaId, out var headerSchemaId);
        var schemaId = !string.IsNullOrWhiteSpace(headerSchemaId)
            ? headerSchemaId
            : decodedEvent is IEvent @event
                ? @event.SchemaId
                : null;

        if (string.IsNullOrWhiteSpace(schemaId)
            || !routeCatalog.TryGetRouteForSchema(schemaId, out var route)
            || !consumerPolicyCatalog.TryGet(route, out var descriptor))
            return null;

        return string.IsNullOrWhiteSpace(descriptor.IdempotencyKey)
            ? null
            : descriptor.IdempotencyKey.Trim();
    }

    private static bool IsEventIdKey(string idempotencyKey)
        => string.Equals(idempotencyKey, "eventId", StringComparison.OrdinalIgnoreCase);

    private static IdempotencyToken CreateEventIdToken(
        string consumerName,
        Guid eventId,
        IReadOnlyDictionary<string, string?> headers,
        string logicalRoute,
        string? schemaId,
        int? schemaVersion)
    {
        if (TryResolveReplayId(headers, out var replayId))
            return IdempotencyTokenFactory.ForConsumerReplay(
                consumerName,
                eventId,
                replayId,
                logicalRoute,
                schemaId,
                schemaVersion);

        return IdempotencyTokenFactory.ForConsumer(
            consumerName,
            eventId,
            logicalRoute,
            schemaId,
            schemaVersion);
    }

    private static IdempotencyToken CreateBusinessKeyToken(
        string consumerName,
        string idempotencyKey,
        IReadOnlyDictionary<string, string?> headers,
        string logicalRoute,
        string? schemaId,
        int? schemaVersion)
    {
        if (TryResolveReplayId(headers, out var replayId))
            return IdempotencyTokenFactory.ForConsumerReplayKey(
                consumerName,
                idempotencyKey,
                replayId,
                logicalRoute,
                schemaId,
                schemaVersion);

        return IdempotencyTokenFactory.ForConsumerKey(
            consumerName,
            idempotencyKey,
            logicalRoute,
            schemaId,
            schemaVersion);
    }

    private static bool TryResolveReplayId(IReadOnlyDictionary<string, string?> headers, out string replayId)
    {
        replayId = string.Empty;

        if (!headers.TryGetValue(ReplayedHeaderName, out var replayedValue)
            || !string.Equals(replayedValue, "true", StringComparison.OrdinalIgnoreCase))
        {
            return false;
        }

        if (!headers.TryGetValue(ReplayIdHeaderName, out var headerValue)
            || string.IsNullOrWhiteSpace(headerValue))
        {
            return false;
        }

        replayId = headerValue.Trim();
        return true;
    }

    private (string? SchemaId, int? SchemaVersion) GetSchemaMetadata(
        IReadOnlyDictionary<string, string?> headers,
        object? decodedEvent)
    {
        var decodedSchemaId = decodedEvent is IEvent @event ? @event.SchemaId : null;
        int? decodedSchemaVersion = decodedEvent is IEvent versionedEvent ? versionedEvent.Version : null;
        var schemaId = headers.TryGetValue(envelopeProfile.Headers.SchemaId, out var headerSchemaId)
            && !string.IsNullOrWhiteSpace(headerSchemaId)
                ? headerSchemaId
                : decodedSchemaId;
        var schemaVersion = headers.TryGetValue(envelopeProfile.Headers.SchemaVersion, out var headerSchemaVersion)
            && int.TryParse(headerSchemaVersion, NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsedVersion)
                ? parsedVersion
                : decodedSchemaVersion;

        return (schemaId, schemaVersion);
    }

    private static string? TryReadProperty(
        object source,
        string propertyPath,
        string logicalRoute)
    {
        if (string.IsNullOrWhiteSpace(propertyPath))
            return null;

        var accessor = AccessorCache.GetOrAdd(
            (source.GetType(), propertyPath),
            static key => BuildAccessor(key.Type, key.PropertyPath));

        var value = accessor(source);
        if (value is null)
            return null;

        return value switch
        {
            string text when string.IsNullOrWhiteSpace(text) => null,
            string text => text.Trim(),
            char character => character.ToString(),
            Guid guid when guid == Guid.Empty => null,
            Guid guid => guid.ToString("D"),
            DateTime dateTime => dateTime.ToString("O", CultureInfo.InvariantCulture),
            DateTimeOffset dateTimeOffset => dateTimeOffset.ToString("O", CultureInfo.InvariantCulture),
            DateOnly dateOnly => dateOnly.ToString("O", CultureInfo.InvariantCulture),
            TimeOnly timeOnly => timeOnly.ToString("O", CultureInfo.InvariantCulture),
            TimeSpan timeSpan => timeSpan.ToString("c", CultureInfo.InvariantCulture),
            Uri uri => uri.ToString(),
            Enum enumValue => enumValue.ToString("G"),
            bool boolean => boolean ? bool.TrueString : bool.FalseString,
            byte or sbyte or short or ushort or int or uint or long or ulong or Int128 or UInt128
                or Half or float or double or decimal => ((IFormattable)value).ToString(null, CultureInfo.InvariantCulture),
            _ => throw new IdempotencyKeyResolutionException(
                logicalRoute,
                propertyPath,
                source.GetType(),
                value.GetType())
        };
    }

    private static Func<object, object?> BuildAccessor(Type sourceType, string propertyPath)
    {
        var members = propertyPath.Split('.', StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries);
        if (members is [])
            return _ => null;

        var properties = new PropertyInfo[members.Length];
        var currentType = sourceType;

        for (var index = 0; index < members.Length; index++)
        {
            var property = ResolveProperty(currentType, members[index]);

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

    private static PropertyInfo? ResolveProperty(Type sourceType, string serializedPropertyName)
    {
        var properties = sourceType.GetProperties(BindingFlags.Public | BindingFlags.Instance);
        var serializedProperty = properties.FirstOrDefault(property =>
            string.Equals(
                property.GetCustomAttribute<JsonPropertyNameAttribute>()?.Name,
                serializedPropertyName,
                StringComparison.Ordinal));

        return serializedProperty
               ?? sourceType.GetProperty(
                   serializedPropertyName,
                   BindingFlags.Public | BindingFlags.Instance | BindingFlags.IgnoreCase);
    }
}
