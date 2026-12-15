namespace Contracts.Events;

/// <summary>
/// Exposes envelope metadata that may be hydrated from authoritative transport headers after payload decoding.
/// </summary>
public interface IMutableEventEnvelopeMetadata
{
    Guid EventId { get; set; }

    string SchemaId { get; set; }

    int Version { get; set; }

    string EventType { get; set; }

    string? CorrelationId { get; set; }
}
