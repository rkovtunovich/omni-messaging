using System.Text.Json;

namespace Infrastructure.Messaging.Serialization;

public interface IEventPayloadMetadataProbe
{
    bool TryProbe(
        ReadOnlyMemory<byte> payload,
        out string? schemaId,
        out int? schemaVersion);
}

public sealed class JsonEventPayloadMetadataProbe : IEventPayloadMetadataProbe
{
    public bool TryProbe(
        ReadOnlyMemory<byte> payload,
        out string? schemaId,
        out int? schemaVersion)
    {
        schemaId = null;
        schemaVersion = default;

        if (payload.IsEmpty)
            return false;

        try
        {
            var reader = new Utf8JsonReader(payload.Span, true, default);

            while (reader.Read())
            {
                if (reader.TokenType is not JsonTokenType.PropertyName || reader.CurrentDepth is not 1)
                    continue;

                if (reader.ValueTextEquals("schemaId"u8) && reader.Read() && reader.TokenType is JsonTokenType.String)
                {
                    schemaId = reader.GetString();
                }
                else if (reader.ValueTextEquals("version"u8) && reader.Read())
                {
                    schemaVersion = reader.TokenType is JsonTokenType.Number && reader.TryGetInt32(out var parsedVersion)
                        ? parsedVersion
                        : schemaVersion;
                }

                if (schemaId is not null && schemaVersion is not null)
                    return true;
            }

            return schemaId is not null || schemaVersion is not null;
        }
        catch (JsonException)
        {
            return false;
        }
    }
}
