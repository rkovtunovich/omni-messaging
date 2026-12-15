namespace Infrastructure.Messaging.Idempotency.Abstractions;

/// <summary>
/// Represents a persisted consumer retry attempt counter.
/// </summary>
/// <param name="Attempt">The current retry-budget attempt.</param>
/// <param name="FirstSeenAtUtc">The first UTC time this transport record was observed.</param>
/// <param name="LastSeenAtUtc">The most recent UTC time this transport record was observed.</param>
public sealed record ConsumerRetryAttempt(
    int Attempt,
    DateTimeOffset FirstSeenAtUtc,
    DateTimeOffset LastSeenAtUtc);
