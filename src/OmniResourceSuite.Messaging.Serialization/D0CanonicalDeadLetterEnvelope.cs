using System.Security.Cryptography;
using System.Text;

namespace Infrastructure.Messaging.Serialization;

/// <summary>
/// Versioned canonical D0 archive record used by both the consumer-owned escrow
/// writer and the governed recovery tool.
/// </summary>
public sealed record D0CanonicalDeadLetterEnvelope(
    int EnvelopeVersion,
    string ArchiveIdentity,
    D0ReplayCriticalInput ReplayInput,
    DeadLetterReasonCategory FailureReason,
    string FailureDescription,
    DateTimeOffset FailedAtUtc);

/// <summary>
/// Immutable replay-critical content protected by the canonical envelope hash.
/// </summary>
public sealed record D0ReplayCriticalInput(
    TransportDeliveryIdentity DeliveryIdentity,
    string? EventId,
    string? SchemaId,
    string? SchemaVersion,
    string? ContentType,
    string? CorrelationId,
    string? TraceParent,
    IReadOnlyDictionary<string, string?> Headers,
    byte[] Payload,
    string DeadLetterDestination);

public static class D0ArchiveIdentity
{
    public static string Create(
        D0ReplayCriticalInput replayInput,
        string replayInputHash)
    {
        ArgumentNullException.ThrowIfNull(replayInput);
        ArgumentException.ThrowIfNullOrWhiteSpace(replayInputHash);

        var eventIdentity = string.IsNullOrWhiteSpace(replayInput.EventId)
            ? $"replay-input:{replayInputHash}"
            : replayInput.EventId;
        var deliveryIdentity = replayInput.DeliveryIdentity;
        var identityBytes = Encoding.UTF8.GetBytes(
            $"{deliveryIdentity.TransportName}\n{deliveryIdentity.SubscriptionKey}\n{deliveryIdentity.DestinationKey}\n{deliveryIdentity.StableDeliveryKey}\n{eventIdentity}");

        return Convert.ToHexString(SHA256.HashData(identityBytes))
            .ToLowerInvariant();
    }
}
