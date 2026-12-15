namespace Infrastructure.Messaging.Kafka;

/// <summary>
/// Defines consumer commit batching and interval settings.
/// </summary>
public sealed record ConsumerCommitOptions(bool EnableAutoCommit, int BatchSize, TimeSpan Interval);
