namespace Infrastructure.Messaging.Idempotency.Abstractions;

/// <summary>
/// Represents a claim result from the idempotency store.
/// </summary>
/// <param name="Status">The claim status.</param>
/// <param name="RecordId">The backing record identifier when persisted.</param>
/// <param name="Attempt">The attempt count associated with the claim.</param>
/// <param name="LockedUntilUtc">The UTC time the claim is locked until, if applicable.</param>
public sealed record IdempotencyClaim(
    IdempotencyClaimStatus Status,
    Guid? RecordId,
    int Attempt,
    DateTimeOffset? LockedUntilUtc = null);
