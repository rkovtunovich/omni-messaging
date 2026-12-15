namespace Infrastructure.Messaging.Idempotency.Abstractions;

/// <summary>
/// Represents the outcome of an idempotency claim attempt.
/// </summary>
public enum IdempotencyClaimStatus
{
    /// <summary>
    /// The caller owns processing and should proceed.
    /// </summary>
    Proceed,
    /// <summary>
    /// Processing completed previously; skip duplicate work.
    /// </summary>
    AlreadyProcessed,
    /// <summary>
    /// Another owner is currently processing the token.
    /// </summary>
    InProgressOther,
    /// <summary>
    /// Processing failed previously and was finalized.
    /// </summary>
    PreviouslyFailed
}
