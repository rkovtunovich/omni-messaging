namespace Infrastructure.Messaging.Idempotency.Abstractions;

/// <summary>
/// Describes the consumer and message metadata associated with a retry attempt.
/// </summary>
/// <param name="ConsumerName">The logical consumer name.</param>
/// <param name="LogicalRoute">The logical route associated with the delivery.</param>
/// <param name="SchemaId">The event schema identifier when known.</param>
/// <param name="SchemaVersion">The event schema version when known.</param>
/// <param name="ContentType">The event content type when known.</param>
public sealed record ConsumerRetryAttemptMetadata(
    string ConsumerName,
    string LogicalRoute,
    string? SchemaId = null,
    int? SchemaVersion = null,
    string? ContentType = null);
