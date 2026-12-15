using System.Collections;
using System.Collections.Concurrent;
using System.Globalization;
using System.Linq;
using System.Reflection;
using System.Runtime.Serialization;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization;
using System.Text.RegularExpressions;
using Avro;
using Avro.Generic;
using Avro.IO;
using Contracts.Events;
using Infrastructure.Messaging.Runtime.Envelopes;
using MessagePack;
using Microsoft.Extensions.Logging;

namespace Infrastructure.Messaging.Serialization;

/// <summary>
/// Event codec for Avro payloads that honors the selected envelope profile and serializes POCO contracts.
/// </summary>
public sealed partial class AvroEventCodec(
    EventEnvelopeProfile envelopeProfile,
    ILogger<AvroEventCodec> logger) : IEventCodec
{
    private const string AvroNull = "null";
    private readonly ConcurrentDictionary<Type, RecordSchema> _schemaCache = new();
    private readonly ConcurrentDictionary<Type, IReadOnlyDictionary<string, PropertyInfo>> _propertyCache = new();
    private readonly EventEnvelopeHeaderNames headerNames =
        (envelopeProfile ?? throw new ArgumentNullException(nameof(envelopeProfile))).Headers;
    private readonly ILogger<AvroEventCodec> _logger = logger ?? throw new ArgumentNullException(nameof(logger));

    public string ContentType => "application/avro";

    public EventMetadata ReadEnvelope(IReadOnlyDictionary<string, string?> headers, ReadOnlyMemory<byte> payload, JsonSerializerOptions serializerOptions)
    {
        ArgumentNullException.ThrowIfNull(headers);
        ArgumentNullException.ThrowIfNull(serializerOptions);

        var contentType = headers.GetHeaderValue(headerNames.ContentType) ?? ContentType;
        var schemaId = headers.GetHeaderValue(headerNames.SchemaId);
        var schemaVersion = headers.GetHeaderValue(headerNames.SchemaVersion).ToSchemaVersion();

        if (string.IsNullOrWhiteSpace(schemaId) || schemaVersion is null)
            throw new UnknownSchemaException(schemaId, schemaVersion, "Schema metadata could not be resolved from headers.");

        return new EventMetadata(schemaId, schemaVersion.Value, EventCodecRegistry.NormalizeContentType(contentType));
    }

    public object Decode(ReadOnlyMemory<byte> payload, Type eventType, JsonSerializerOptions serializerOptions)
    {
        ArgumentNullException.ThrowIfNull(eventType);
        ArgumentNullException.ThrowIfNull(serializerOptions);

        var eventTypeName = eventType.FullName ?? eventType.Name;

        if (!typeof(IEvent).IsAssignableFrom(eventType))
            throw new DecodeException(eventTypeName, ContentType, $"Type '{eventTypeName}' must implement {nameof(IEvent)} to be deserialized.");

        try
        {
            var schema = _schemaCache.GetOrAdd(eventType, BuildSchema);
            using var stream = new MemoryStream(payload.ToArray());
            var decoder = new BinaryDecoder(stream);
            var reader = new GenericDatumReader<GenericRecord>(schema, schema);
            var record = reader.Read(new GenericRecord(schema), decoder);

            return BuildObject(record, eventType, schema)
                ?? throw new DecodeException(eventTypeName, ContentType, "Avro codec returned null instance.");
        }
        catch (DecodeException)
        {
            throw;
        }
        catch (AvroException avroException)
        {
            _logger.LogError(avroException, "Avro decoding failed for event type {EventType} with content type {ContentType}.", eventTypeName, ContentType);
            throw new DecodeException(eventTypeName, ContentType, "Avro decoding failed.", avroException);
        }
        catch (Exception exception)
        {
            _logger.LogError(exception, "Unexpected error while decoding Avro event type {EventType} with content type {ContentType}.", eventTypeName, ContentType);
            throw new DecodeException(eventTypeName, ContentType, "Avro decoding failed.", exception);
        }
    }

    public ReadOnlyMemory<byte> Encode(object @event, JsonSerializerOptions serializerOptions)
    {
        ArgumentNullException.ThrowIfNull(@event);
        ArgumentNullException.ThrowIfNull(serializerOptions);

        var eventType = @event.GetType();
        var eventTypeName = eventType.FullName ?? eventType.Name;

        try
        {
            var schema = _schemaCache.GetOrAdd(eventType, BuildSchema);
            using var stream = new MemoryStream();
            var encoder = new BinaryEncoder(stream);
            var writer = new GenericDatumWriter<GenericRecord>(schema);
            var record = BuildGenericRecord(@event, schema);
            writer.Write(record, encoder);
            return stream.ToArray();
        }
        catch (AvroException avroException)
        {
            _logger.LogError(avroException, "Avro encoding failed for event type {EventType} with content type {ContentType}.", eventTypeName, ContentType);
            throw new EncodeException(eventTypeName, ContentType, "Avro encoding failed.", avroException);
        }
        catch (Exception exception)
        {
            _logger.LogError(exception, "Unexpected error while encoding Avro event type {EventType} with content type {ContentType}.", eventTypeName, ContentType);
            throw new EncodeException(eventTypeName, ContentType, "Avro encoding failed.", exception);
        }
    }

    public OutboundTransportMessage WriteEnvelope(
        OutboundTransportMessage outboundEvent,
        JsonSerializerOptions serializerOptions)
    {
        ArgumentNullException.ThrowIfNull(outboundEvent);
        ArgumentNullException.ThrowIfNull(serializerOptions);

        return outboundEvent.WithNormalizedEnvelope(headerNames);
    }

    private GenericRecord BuildGenericRecord(object value, RecordSchema schema)
    {
        var record = new GenericRecord(schema);
        var propertyMap = _propertyCache.GetOrAdd(value.GetType(), BuildPropertyMap);

        foreach (var field in schema.Fields)
        {
            if (!propertyMap.TryGetValue(field.Name, out var property))
            {
                record.Add(field.Name, ConvertToAvroValue(null, field.Schema));
                continue;
            }

            var rawValue = property.GetValue(value);
            var avroValue = ConvertToAvroValue(rawValue, field.Schema);
            record.Add(field.Name, avroValue);
        }

        return record;
    }

    private object? BuildObject(GenericRecord record, Type targetType, RecordSchema schema)
    {
        var instance = Activator.CreateInstance(targetType);
        if (instance is null)
            return null;

        var propertyMap = _propertyCache.GetOrAdd(targetType, BuildPropertyMap);

        foreach (var field in schema.Fields)
        {
            if (!propertyMap.TryGetValue(field.Name, out var property) || !property.CanWrite)
                continue;

            var clrValue = ConvertFromAvroValue(record[field.Name], property.PropertyType, field.Schema);
            property.SetValue(instance, clrValue);
        }

        return instance;
    }

    private object? ConvertFromAvroValue(object? value, Type targetType, Schema schema)
    {
        var (underlyingType, isNullable) = UnwrapNullable(targetType);

        if (schema.Tag is Schema.Type.Union)
        {
            var union = (UnionSchema)schema;
            if (value is null)
                return null;

            var targetSchema = union.Schemas.FirstOrDefault(static s => s.Tag != Schema.Type.Null);
            if (targetSchema is null)
                throw new InvalidOperationException("Union schema does not contain a non-null branch.");

            return ConvertFromAvroValue(value, underlyingType, targetSchema);
        }

        if (value is null)
            return isNullable ? null : GetDefault(underlyingType);

        return schema.Tag switch
        {
            Schema.Type.Record => BuildRecordValue((GenericRecord)value, underlyingType, (RecordSchema)schema),
            Schema.Type.Array => BuildArrayValue((object[])value, underlyingType, (ArraySchema)schema),
            Schema.Type.Boolean => Convert.ChangeType(value, typeof(bool), CultureInfo.InvariantCulture),
            Schema.Type.Int => Convert.ChangeType(value, typeof(int), CultureInfo.InvariantCulture),
            Schema.Type.Long => Convert.ChangeType(value, typeof(long), CultureInfo.InvariantCulture),
            Schema.Type.Double => Convert.ChangeType(value, typeof(double), CultureInfo.InvariantCulture),
            Schema.Type.String => ConvertStringValue(value, underlyingType),
            Schema.Type.Null when isNullable => null,
            _ => value
        };
    }

    private object? BuildRecordValue(GenericRecord record, Type targetType, RecordSchema schema)
    {
        return BuildObject(record, targetType, schema);
    }

    private object? BuildArrayValue(object[] values, Type targetType, ArraySchema schema)
    {
        var elementType = targetType.IsArray
            ? targetType.GetElementType() ?? typeof(object)
            : TryGetEnumerableElementType(targetType, out var inferred)
                ? inferred
                : typeof(object);

        var converted = values
            .Select(value => ConvertFromAvroValue(value, elementType, schema.ItemSchema))
            .ToList();

        if (targetType.IsArray)
        {
            var array = Array.CreateInstance(elementType, converted.Count);
            for (var index = 0; index < converted.Count; index++)
                array.SetValue(converted[index], index);
            return array;
        }

        if (typeof(IList).IsAssignableFrom(targetType))
        {
            var list = (IList?)Activator.CreateInstance(targetType) ?? new List<object?>();
            foreach (var item in converted)
                list.Add(item);
            return list;
        }

        if (TryGetCollectionElementType(targetType, out var collectionElement))
        {
            var list = (IList)Activator.CreateInstance(typeof(List<>).MakeGenericType(collectionElement))!;
            foreach (var item in converted)
                list.Add(item);
            return list;
        }

        return converted.ToArray();
    }

    private static object? ConvertStringValue(object value, Type targetType)
    {
        ArgumentNullException.ThrowIfNull(value);

        if (targetType.IsEnum)
            return ParseEnumValue(targetType, value.ToString());

        if (targetType == typeof(string))
            return value.ToString();

        if (targetType == typeof(Guid) && Guid.TryParse(value.ToString(), out var guid))
            return guid;

        if (targetType == typeof(DateTimeOffset) &&
            DateTimeOffset.TryParse(value.ToString(), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var offset))
            return offset;

        if (targetType == typeof(DateTime) &&
            DateTime.TryParse(value.ToString(), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var dateTime))
            return dateTime;

        if (targetType == typeof(decimal) && decimal.TryParse(value.ToString(), NumberStyles.Any, CultureInfo.InvariantCulture, out var dec))
            return dec;

        return Convert.ChangeType(value, targetType, CultureInfo.InvariantCulture);
    }

    private object? ConvertToAvroValue(object? value, Schema schema)
    {
        if (value is Enum enumValue)
            return GetEnumSerializedValue(enumValue);

        return schema.Tag switch
        {
            Schema.Type.Null => null,
            Schema.Type.Union => ConvertUnionValue(value, (UnionSchema)schema),
            Schema.Type.Array => ConvertArrayValue(value, (ArraySchema)schema),
            Schema.Type.Record => value is null ? null : BuildGenericRecord(value, (RecordSchema)schema),
            Schema.Type.Boolean => value is bool boolean ? boolean : ConvertBoolean(value),
            Schema.Type.Int => ConvertInt(value),
            Schema.Type.Long => ConvertLong(value),
            Schema.Type.Double => ConvertDouble(value),
            Schema.Type.String => ConvertString(value),
            _ => value?.ToString()
        };
    }

    private static bool ConvertBoolean(object? value)
    {
        if (value is null)
            throw new InvalidOperationException("Value for Avro boolean cannot be null.");

        try
        {
            return Convert.ToBoolean(value, CultureInfo.InvariantCulture);
        }
        catch (Exception exception) when (exception is FormatException or InvalidCastException)
        {
            throw new InvalidOperationException($"Value '{value}' cannot be converted to Avro boolean.", exception);
        }
    }

    private static int ConvertInt(object? value)
    {
        if (value is null)
            throw new InvalidOperationException("Value for Avro int cannot be null.");

        try
        {
            return Convert.ToInt32(value, CultureInfo.InvariantCulture);
        }
        catch (Exception exception) when (exception is FormatException or InvalidCastException or OverflowException)
        {
            throw new InvalidOperationException($"Value '{value}' cannot be converted to Avro int.", exception);
        }
    }

    private static long ConvertLong(object? value)
    {
        if (value is null)
            throw new InvalidOperationException("Value for Avro long cannot be null.");

        try
        {
            return Convert.ToInt64(value, CultureInfo.InvariantCulture);
        }
        catch (Exception exception) when (exception is FormatException or InvalidCastException or OverflowException)
        {
            throw new InvalidOperationException($"Value '{value}' cannot be converted to Avro long.", exception);
        }
    }

    private static double ConvertDouble(object? value)
    {
        if (value is null)
            throw new InvalidOperationException("Value for Avro double cannot be null.");

        try
        {
            return Convert.ToDouble(value, CultureInfo.InvariantCulture);
        }
        catch (Exception exception) when (exception is FormatException or InvalidCastException or OverflowException)
        {
            throw new InvalidOperationException($"Value '{value}' cannot be converted to Avro double.", exception);
        }
    }

    private object? ConvertUnionValue(object? value, UnionSchema union)
    {
        if (value is null)
            return null;

        var targetSchema = union.Schemas.FirstOrDefault(static s => s.Tag != Schema.Type.Null);
        if (targetSchema is null)
            throw new InvalidOperationException("Union schema does not contain a non-null branch.");

        return ConvertToAvroValue(value, targetSchema);
    }

    private object?[] ConvertArrayValue(object? value, ArraySchema schema)
    {
        if (value is not IEnumerable enumerable)
            return Array.Empty<object>();

        var items = new List<object?>();
        foreach (var item in enumerable)
            items.Add(ConvertToAvroValue(item, schema.ItemSchema));

        return items.ToArray();
    }

    private static string ConvertString(object? value)
    {
        return value switch
        {
            null => string.Empty,
            Guid guid => guid.ToString(),
            DateTimeOffset offset => offset.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture),
            DateTime dateTime => dateTime.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture),
            decimal dec => dec.ToString(CultureInfo.InvariantCulture),
            _ => value.ToString() ?? string.Empty
        };
    }

    private static RecordSchema BuildSchema(Type type)
    {
        var schemaNode = BuildSchemaNode(type, allowNull: false);
        return Schema.Parse(schemaNode.ToJsonString()) as RecordSchema
            ?? throw new InvalidOperationException($"Failed to build Avro schema for '{type.FullName}'.");
    }

    private static JsonNode BuildSchemaNode(Type type, bool allowNull = true)
    {
        var (underlyingType, isNullable) = UnwrapNullable(type);
        var coreSchema = BuildSchemaNodeCore(underlyingType);

        if (!allowNull || !isNullable)
            return coreSchema;

        return new JsonArray(JsonValue.Create(AvroNull), coreSchema);
    }

    private static JsonNode BuildSchemaNodeCore(Type type)
    {
        if (type.IsEnum)
            return JsonValue.Create("string")!;

        if (type == typeof(string) || type == typeof(Guid) || type == typeof(DateTimeOffset) || type == typeof(DateTime) || type == typeof(decimal))
            return JsonValue.Create("string")!;

        if (type == typeof(bool))
            return JsonValue.Create("boolean")!;

        if (type == typeof(int) || type == typeof(short) || type == typeof(byte))
            return JsonValue.Create("int")!;

        if (type == typeof(long))
            return JsonValue.Create("long")!;

        if (type == typeof(double) || type == typeof(float))
            return JsonValue.Create("double")!;

        if (TryGetEnumerableElementType(type, out var elementType))
        {
            return new JsonObject
            {
                ["type"] = "array",
                ["items"] = BuildSchemaNode(elementType)
            };
        }

        var record = new JsonObject
        {
            ["type"] = "record",
            ["name"] = SanitizeName(type.Name)
        };

        if (!string.IsNullOrWhiteSpace(type.Namespace))
            record["namespace"] = SanitizeNamespace(type.Namespace);

        var fields = new JsonArray();

        foreach (var property in GetSerializableProperties(type))
        {
            var fieldSchema = BuildSchemaNode(property.PropertyType);
            var field = new JsonObject
            {
                ["name"] = ResolvePropertyName(property),
                ["type"] = fieldSchema
            };

            if (fieldSchema is JsonArray array && array.Any(static node => node is JsonValue value && value.ToString() is AvroNull))
                field["default"] = null;

            fields.Add(field);
        }

        record["fields"] = fields;
        return record;
    }

    private static IReadOnlyDictionary<string, PropertyInfo> BuildPropertyMap(Type type)
    {
        return GetSerializableProperties(type)
            .ToDictionary(ResolvePropertyName, property => property, StringComparer.Ordinal);
    }

    private static IEnumerable<PropertyInfo> GetSerializableProperties(Type type)
    {
        return type
            .GetProperties(BindingFlags.Instance | BindingFlags.Public)
            .Where(property => property.CanRead
                               && property.GetIndexParameters().Length is 0
                               && property.GetCustomAttribute<JsonExtensionDataAttribute>() is null)
            .OrderBy(static property => property.GetCustomAttribute<KeyAttribute>()?.IntKey ?? int.MaxValue)
            .ThenBy(ResolvePropertyName, StringComparer.Ordinal);
    }

    private static string ResolvePropertyName(PropertyInfo property)
    {
        var jsonName = property.GetCustomAttribute<JsonPropertyNameAttribute>()?.Name;
        if (!string.IsNullOrWhiteSpace(jsonName))
            return jsonName;

        if (string.IsNullOrEmpty(property.Name))
            return string.Empty;

        return property.Name.Length is 1
            ? char.ToLowerInvariant(property.Name[0]).ToString(CultureInfo.InvariantCulture)
            : string.Concat(char.ToLowerInvariant(property.Name[0]), property.Name[1..]);
    }

    private static object ParseEnumValue(Type targetType, string? rawValue)
    {
        if (string.IsNullOrWhiteSpace(rawValue))
            return Activator.CreateInstance(targetType) ?? throw new InvalidOperationException($"Failed to create enum instance for '{targetType.Name}'.");

        if (Enum.TryParse(targetType, rawValue, ignoreCase: true, out var parsed))
            return parsed;

        var enumMember = targetType
            .GetFields(BindingFlags.Public | BindingFlags.Static)
            .Select(field => (field, member: field.GetCustomAttribute<EnumMemberAttribute>()))
            .FirstOrDefault(entry => entry.member?.Value?.Equals(rawValue, StringComparison.OrdinalIgnoreCase) is true);

        if (enumMember.field is not null)
            return Enum.Parse(targetType, enumMember.field.Name, ignoreCase: true);

        throw new InvalidOperationException($"Value '{rawValue}' cannot be parsed as '{targetType.Name}'.");
    }

    private static string GetEnumSerializedValue(Enum value)
    {
        var field = value.GetType().GetField(value.ToString());
        var enumMember = field?.GetCustomAttribute<EnumMemberAttribute>();
        return enumMember?.Value ?? value.ToString();
    }

    private static string SanitizeName(string? name)
    {
        if (string.IsNullOrWhiteSpace(name))
            return "Unnamed";

        return NonAlphanumericRegex().Replace(name, "_");
    }

    private static string SanitizeNamespace(string? value)
    {
        if (string.IsNullOrWhiteSpace(value))
            return string.Empty;

        var components = value.Split('.', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
        return string.Join('.', components.Select(SanitizeName));
    }

    private static (Type UnderlyingType, bool IsNullable) UnwrapNullable(Type type)
    {
        if (type.IsGenericType && type.GetGenericTypeDefinition() == typeof(Nullable<>))
            return (Nullable.GetUnderlyingType(type) ?? type, true);

        return (type, !type.IsValueType);
    }

    private static bool TryGetEnumerableElementType(Type type, out Type elementType)
    {
        if (type.IsArray)
        {
            elementType = type.GetElementType() ?? typeof(object);
            return true;
        }

        var enumerableInterface = type.GetInterfaces()
            .Concat([type])
            .FirstOrDefault(static t => t.IsGenericType && t.GetGenericTypeDefinition() == typeof(IEnumerable<>));

        if (enumerableInterface is not null)
        {
            elementType = enumerableInterface.GetGenericArguments()[0];
            return true;
        }

        elementType = typeof(object);
        return false;
    }

    private static bool TryGetCollectionElementType(Type type, out Type elementType)
    {
        var collectionInterface = type.GetInterfaces()
            .Concat([type])
            .FirstOrDefault(static t => t.IsGenericType && t.GetGenericTypeDefinition() == typeof(ICollection<>));

        if (collectionInterface is not null)
        {
            elementType = collectionInterface.GetGenericArguments()[0];
            return true;
        }

        elementType = typeof(object);
        return false;
    }

    private static object? GetDefault(Type type) => type.IsValueType ? Activator.CreateInstance(type) : null;

    [GeneratedRegex("[^A-Za-z0-9_]")]
    private static partial Regex NonAlphanumericRegex();
}
