using Infrastructure.Messaging.Runtime.Envelopes;

namespace Infrastructure.Messaging.Serialization;

/// <summary>
/// Resolves event schema metadata from headers and optional payload probing.
/// </summary>
public sealed class EventMetadataReader(
    EventEnvelopeProfile envelopeProfile,
    IEventPayloadMetadataProbe? payloadMetadataProbe = null) : IEventMetadataReader
{
    private static readonly IEventPayloadMetadataProbe DefaultPayloadMetadataProbe =
        new JsonEventPayloadMetadataProbe();
    private readonly EventEnvelopeHeaderNames headerNames =
        (envelopeProfile ?? throw new ArgumentNullException(nameof(envelopeProfile))).Headers;

    public EventMetadata Read(EventDeserializationRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);

        var contentType = request.Headers.GetHeaderValue(headerNames.ContentType) ?? request.RouteDescriptor.DefaultContentType;
        var schemaId = request.Headers.GetHeaderValue(headerNames.SchemaId);
        var schemaVersion = GetSchemaVersion(request.Headers, headerNames.SchemaVersion);

        var metadataProbe = payloadMetadataProbe ?? DefaultPayloadMetadataProbe;
        if ((string.IsNullOrWhiteSpace(schemaId) || schemaVersion is null)
            && metadataProbe.TryProbe(request.Payload, out var probedSchemaId, out var probedVersion))
        {
            schemaId ??= probedSchemaId;
            schemaVersion ??= probedVersion;
            contentType ??= request.RouteDescriptor.DefaultContentType;
        }

        if (string.IsNullOrWhiteSpace(schemaId) || schemaVersion is null)
            throw new UnknownSchemaException(schemaId, schemaVersion, "Schema metadata could not be resolved from headers or payload.");

        return new EventMetadata(schemaId, schemaVersion.Value, contentType ?? request.RouteDescriptor.DefaultContentType);
    }

    private static int? GetSchemaVersion(IReadOnlyDictionary<string, string?> headers, string headerName)
    {
        var rawValue = headers.GetHeaderValue(headerName);
        if (string.IsNullOrWhiteSpace(rawValue))
            return null;

        return int.TryParse(rawValue, out var parsed) ? parsed : null;
    }
}
