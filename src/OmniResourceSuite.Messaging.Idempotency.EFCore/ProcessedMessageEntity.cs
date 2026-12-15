namespace Infrastructure.Messaging.Idempotency;

/// <summary>
/// Tracks consumer idempotency state for a processed message.
/// </summary>
public sealed class ProcessedMessageEntity
{
    public Guid Id { get; set; }

    public required string Scope { get; init; }

    public required string Key { get; init; }

    public required IdempotencyProcessingState State { get; set; }

    public required string OwnerId { get; set; }

    public required int Attempt { get; set; }

    public required DateTimeOffset FirstSeenAtUtc { get; init; }

    public required DateTimeOffset LastSeenAtUtc { get; set; }

    public DateTimeOffset? CompletedAtUtc { get; set; }

    public DateTimeOffset? FailedAtUtc { get; set; }

    public string? LastError { get; set; }

    public string? LogicalRoute { get; set; }

    public string? ContractId { get; set; }

    public int? ContractVersion { get; set; }
}
