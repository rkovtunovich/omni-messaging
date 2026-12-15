using Contracts.Events;

namespace Infrastructure.Messaging.Serialization;

/// <summary>
/// Provides the contextual metadata for an event whose schema could not be resolved during deserialization.
/// </summary>
/// <param name="LogicalRoute">The logical route resolved by the transport adapter.</param>
/// <param name="DeliveryIdentity">Restart-stable identity of the unknown transport delivery.</param>
/// <param name="Headers">The headers associated with the event, preserved for diagnostic and routing purposes.</param>
/// <param name="Envelope">The envelope describing the unknown payload, including schema identifiers and raw bytes when available.</param>
/// <param name="BlobPointer">An optional pointer to a persisted copy of the payload (e.g., blob storage) when raw bytes are offloaded.</param>
public sealed record UnknownEventContext(
    string LogicalRoute,
    TransportDeliveryIdentity DeliveryIdentity,
    IReadOnlyDictionary<string, string?> Headers,
    UnknownEventEnvelope Envelope,
    string? BlobPointer = null);
