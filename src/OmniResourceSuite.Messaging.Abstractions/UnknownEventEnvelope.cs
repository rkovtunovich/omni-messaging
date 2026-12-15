using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace Contracts.Events;

[JsonConverter(typeof(UnknownEventEnvelopeJsonConverter))]
public sealed record class UnknownEventEnvelope : IEvent
{
    public const string UnknownSchemaId = "asyncapi.schema.unknown";
    public const int UnknownSchemaVersion = -1;

    [JsonPropertyName("eventId")]
    public Guid EventId { get; init; }

    [JsonPropertyName("occurredOn")]
    public DateTimeOffset OccurredOn { get; init; }

    [JsonIgnore]
    DateTime IEvent.OccurredOn => OccurredOn.UtcDateTime;

    [JsonIgnore]
    public string SchemaId => UnknownSchemaId;

    [JsonIgnore]
    public int Version => UnknownSchemaVersion;

    [JsonPropertyName("version")]
    public int? RawSchemaVersion { get; init; }

    [JsonIgnore]
    public string EventType => UnknownSchemaId;

    [JsonPropertyName("correlationId")]
    public string? CorrelationId { get; init; }

    [JsonPropertyName("activityId")]
    public string? ActivityId { get; init; }

    [JsonPropertyName("activityType")]
    public string? ActivityType { get; init; }

    [JsonPropertyName("schemaId")]
    public string? RawSchemaId { get; init; }

    [JsonPropertyName("eventType")]
    public string? RawEventType { get; init; }

    [JsonIgnore]
    public string? ContentType { get; init; }

    [JsonIgnore]
    public ReadOnlyMemory<byte> RawPayloadBytes { get; init; } = ReadOnlyMemory<byte>.Empty;

    [JsonIgnore]
    public string RawPayload
    {
        get
        {
            if (rawPayload is not null)
                return rawPayload;

            rawPayload = RawPayloadBytes.IsEmpty ? string.Empty : Encoding.UTF8.GetString(RawPayloadBytes.Span);
            return rawPayload;
        }
    }

    private string? rawPayload;

    public static UnknownEventEnvelope From(
        JsonDocument document,
        string? schemaId = null,
        int? schemaVersion = null,
        string? contentType = null,
        ReadOnlyMemory<byte> rawPayloadBytes = default)
    {
        ArgumentNullException.ThrowIfNull(document);

        var root = document.RootElement;
        var normalizedContentType = NormalizeOrNull(contentType);
        return new UnknownEventEnvelope
        {
            EventId = GetGuidOrDefault(root, "eventId"),
            OccurredOn = GetDateTimeOffsetOrDefault(root, "occurredOn"),
            RawSchemaVersion = schemaVersion ?? GetIntOrDefault(root, "version"),
            CorrelationId = GetStringOrDefault(root, "correlationId"),
            ActivityId = GetStringOrDefault(root, "activityId"),
            ActivityType = GetStringOrDefault(root, "activityType"),
            RawSchemaId = NormalizeOrNull(GetStringOrDefault(root, "schemaId")) ?? NormalizeOrNull(schemaId),
            RawEventType = NormalizeOrNull(GetStringOrDefault(root, "eventType")) ?? NormalizeOrNull(schemaId),
            ContentType = normalizedContentType,
            RawPayloadBytes = ResolveRawPayloadBytes(root, normalizedContentType, rawPayloadBytes),
        };
    }

    /// <summary>
    /// Creates an envelope from raw wire metadata when the payload could not be deserialized.
    /// </summary>
    /// <param name="schemaId">Optional schema identifier observed on the wire; provide when available to preserve diagnostics.</param>
    /// <param name="schemaVersion">Optional schema version observed on the wire; provide when available to preserve diagnostics.</param>
    /// <param name="contentType">Optional content type associated with the payload; provide when available to preserve diagnostics.</param>
    /// <param name="rawPayloadBytes">Raw payload bytes captured from the transport.</param>
    /// <remarks>
    /// Whitespace-only values are normalized to <see langword="null"/>. Supplying schema metadata when available helps retain
    /// observability signals in dead-letter handling and logging.
    /// </remarks>
    public static UnknownEventEnvelope From(
        string? schemaId,
        int? schemaVersion,
        string? contentType,
        ReadOnlyMemory<byte> rawPayloadBytes) =>
        new()
        {
            EventId = Guid.Empty,
            OccurredOn = DateTimeOffset.MinValue,
            RawSchemaVersion = schemaVersion,
            RawSchemaId = NormalizeOrNull(schemaId),
            RawEventType = NormalizeOrNull(schemaId),
            ContentType = NormalizeOrNull(contentType),
            RawPayloadBytes = rawPayloadBytes,
        };

    private static string? NormalizeOrNull(string? value) => string.IsNullOrWhiteSpace(value) ? null : value;

    private static ReadOnlyMemory<byte> ResolveRawPayloadBytes(
        JsonElement root,
        string? contentType,
        ReadOnlyMemory<byte> rawPayloadBytes)
    {
        if (!rawPayloadBytes.IsEmpty)
            return rawPayloadBytes;

        return IsJsonContentType(contentType)
            ? Encoding.UTF8.GetBytes(root.GetRawText())
            : ReadOnlyMemory<byte>.Empty;
    }

    private static bool IsJsonContentType(string? contentType) =>
        string.IsNullOrWhiteSpace(contentType)
        || contentType.Contains("json", StringComparison.OrdinalIgnoreCase);

    private static Guid GetGuidOrDefault(JsonElement root, string propertyName)
    {
        if (!root.TryGetProperty(propertyName, out var property))
            return Guid.Empty;

        if (property.ValueKind == JsonValueKind.String && Guid.TryParse(property.GetString(), out var parsedFromString))
            return parsedFromString;

        return property.ValueKind is JsonValueKind.Null or JsonValueKind.Undefined
            ? Guid.Empty
            : property.TryGetGuid(out var parsedFromToken) ? parsedFromToken : Guid.Empty;
    }

    private static DateTimeOffset GetDateTimeOffsetOrDefault(JsonElement root, string propertyName)
    {
        if (!root.TryGetProperty(propertyName, out var property))
            return DateTimeOffset.MinValue;

        if (property.ValueKind == JsonValueKind.String
            && DateTimeOffset.TryParse(property.GetString(), out var parsedFromString))
            return parsedFromString;

        return property.ValueKind is JsonValueKind.Null or JsonValueKind.Undefined
            ? DateTimeOffset.MinValue
            : property.TryGetDateTimeOffset(out var parsedFromToken) ? parsedFromToken : DateTimeOffset.MinValue;
    }

    private static int? GetIntOrDefault(JsonElement root, string propertyName)
    {
        if (!root.TryGetProperty(propertyName, out var property))
            return null;

        return property.ValueKind == JsonValueKind.Number && property.TryGetInt32(out var parsed)
            ? parsed
            : null;
    }

    private static string? GetStringOrDefault(JsonElement root, string propertyName)
    {
        if (!root.TryGetProperty(propertyName, out var property))
            return null;

        return property.ValueKind == JsonValueKind.String ? property.GetString() : null;
    }
}

internal sealed class UnknownEventEnvelopeJsonConverter : JsonConverter<UnknownEventEnvelope>
{
    public override UnknownEventEnvelope? Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        using var document = JsonDocument.ParseValue(ref reader);
        return UnknownEventEnvelope.From(document);
    }

    public override void Write(Utf8JsonWriter writer, UnknownEventEnvelope value, JsonSerializerOptions options)
    {
        ArgumentNullException.ThrowIfNull(writer);
        ArgumentNullException.ThrowIfNull(value);

        writer.WriteStartObject();
        writer.WriteString("eventId", value.EventId);
        writer.WriteString("occurredOn", value.OccurredOn);
        writer.WriteNumber("version", value.RawSchemaVersion ?? UnknownEventEnvelope.UnknownSchemaVersion);

        if (!string.IsNullOrWhiteSpace(value.CorrelationId))
            writer.WriteString("correlationId", value.CorrelationId);

        if (!string.IsNullOrWhiteSpace(value.ActivityId))
            writer.WriteString("activityId", value.ActivityId);

        if (!string.IsNullOrWhiteSpace(value.ActivityType))
            writer.WriteString("activityType", value.ActivityType);

        writer.WriteString("schemaId", value.RawSchemaId ?? UnknownEventEnvelope.UnknownSchemaId);
        writer.WriteString("eventType", value.RawEventType ?? UnknownEventEnvelope.UnknownSchemaId);
        writer.WriteEndObject();
    }
}
