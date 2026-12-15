namespace Infrastructure.Messaging.Serialization;

/// <summary>
/// Transport-neutral delivery metadata describing a failed message.
/// </summary>
/// <param name="DeliveryIdentity">Restart-stable identity of the failed transport delivery.</param>
/// <param name="Reason">Category explaining why the message was dead-lettered.</param>
/// <param name="Failure">Detailed failure description (exception message, validation summary, etc.).</param>
/// <param name="FailedAtUtc">Timestamp of when the failure occurred.</param>
public sealed record DeadLetterMetadata(
    TransportDeliveryIdentity DeliveryIdentity,
    DeadLetterReasonCategory Reason,
    string Failure,
    DateTimeOffset FailedAtUtc);

/// <summary>
/// Represents the payload sent to a dead-letter queue when an event cannot be processed.
/// </summary>
/// <param name="Metadata">Transport and diagnostic metadata for the dead-lettered message.</param>
/// <param name="Headers">Message headers associated with the failed event.</param>
/// <param name="Payload">Raw payload bytes of the event when available and retained inline.</param>
/// <param name="BlobPointer">Optional pointer to external storage when the payload is offloaded instead of being included inline.</param>
/// <param name="DeadLetterDestination">Optional adapter-owned dead-letter destination override.</param>
public sealed record DeadLetterRecord(
    DeadLetterMetadata Metadata,
    IReadOnlyDictionary<string, string?> Headers,
    ReadOnlyMemory<byte> Payload,
    string? BlobPointer = null,
    string? DeadLetterDestination = null);
