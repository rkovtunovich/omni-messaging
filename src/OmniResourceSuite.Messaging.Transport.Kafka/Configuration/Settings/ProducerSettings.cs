using Confluent.Kafka;

namespace Infrastructure.Messaging.Kafka.Configuration.Settings;

/// <summary>
/// Per-producer configuration overrides for Kafka publishing.
/// </summary>
public class ProducerSettings
{
    public string? SchemaId { get; set; }

    public string? Name { get; set; }

    public CompressionType? CompressionType { get; set; }

    public int? LingerMs { get; set; }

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

    public ProducerClientOptions ResolveClientOptions(ProducerDefaults defaults, ProducerConfig baseConfig)
    {
        ArgumentNullException.ThrowIfNull(defaults);
        ArgumentNullException.ThrowIfNull(baseConfig);

        return new ProducerClientOptions(
            CompressionType ?? defaults.CompressionType,
            LingerMs ?? defaults.LingerMs,
            NormalizePositive(BatchSize ?? defaults.BatchSize ?? baseConfig.BatchSize),
            NormalizeOptionalString(ClientId) ?? NormalizeOptionalString(defaults.ClientId) ?? NormalizeOptionalString(baseConfig.ClientId),
            NormalizePositive(QueueBufferingMaxMessages ?? defaults.QueueBufferingMaxMessages ?? baseConfig.QueueBufferingMaxMessages),
            NormalizePositive(QueueBufferingMaxKbytes ?? defaults.QueueBufferingMaxKbytes ?? baseConfig.QueueBufferingMaxKbytes),
            NormalizePositive(MessageTimeoutMs ?? defaults.MessageTimeoutMs ?? baseConfig.MessageTimeoutMs),
            NormalizePositive(MessageSendMaxRetries ?? defaults.MessageSendMaxRetries ?? baseConfig.MessageSendMaxRetries),
            NormalizePositive(RetryBackoffMs ?? defaults.RetryBackoffMs ?? baseConfig.RetryBackoffMs),
            NormalizePositive(MaxInFlight ?? defaults.MaxInFlight ?? baseConfig.MaxInFlight),
            NormalizeOptionalString(TransactionalId) ?? NormalizeOptionalString(defaults.TransactionalId),
            MaxBlockMs ?? defaults.MaxBlockMs);
    }

    private static int? NormalizePositive(int? value)
    {
        return value is > 0 ? value : null;
    }

    private static string? NormalizeOptionalString(string? value)
    {
        return string.IsNullOrWhiteSpace(value) ? null : value.Trim();
    }
}
