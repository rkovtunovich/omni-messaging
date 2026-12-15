using Confluent.Kafka;

namespace Infrastructure.Messaging.Kafka.Configuration.Settings;

/// <summary>
/// Default producer configuration values applied when overrides are not provided.
/// </summary>
public sealed class ProducerDefaults
{
    public CompressionType CompressionType { get; set; } = CompressionType.Lz4;

    public int LingerMs { get; set; } = 5;

    public int? BatchSize { get; set; }

    public string? ClientId { get; set; }

    public int? QueueBufferingMaxMessages { get; set; }

    public int? QueueBufferingMaxKbytes { get; set; }

    public int? MessageTimeoutMs { get; set; }

    public int? MessageSendMaxRetries { get; set; }

    public int? RetryBackoffMs { get; set; }

    public int? MaxInFlight { get; set; }

    public string? TransactionalId { get; set; }

    public int? MaxBlockMs { get; set; }
}
