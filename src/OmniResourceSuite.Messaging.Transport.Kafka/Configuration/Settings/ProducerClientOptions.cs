namespace Infrastructure.Messaging.Kafka.Configuration.Settings;

/// <summary>
/// Resolved Kafka producer client options after applying defaults and per-producer overrides.
/// </summary>
public sealed record ProducerClientOptions(
    CompressionType CompressionType,
    int LingerMs,
    int? BatchSize,
    string? ClientId,
    int? QueueBufferingMaxMessages,
    int? QueueBufferingMaxKbytes,
    int? MessageTimeoutMs,
    int? MessageSendMaxRetries,
    int? RetryBackoffMs,
    int? MaxInFlight,
    string? TransactionalId,
    int? MaxBlockMs);
