namespace Infrastructure.Messaging.Kafka.Configuration.Settings;

/// <summary>
/// Root configuration settings for Kafka messaging.
/// </summary>
public class KafkaSettings
{
    public const string SectionName = "Kafka";

    public string BootstrapServers { get; set; } = null!;

    public KafkaSecuritySettings Security { get; init; } = new();

    public bool ValidateTopology { get; set; } = true;

    public bool? StrictTopology { get; set; }

    public bool? StrictEventId { get; set; }

    public string? Debug { get; set; }

    [Obsolete("Kafka:CreateTopicsOnStartup is deprecated. Remove it from configuration and rely on the Kafka provisioner/TopicCatalog for spec-driven topic governance. This setting will be removed in a future release.")]
    public bool CreateTopicsOnStartup { get; init; }

    public int? CommitBatchSize { get; set; }

    public int? CommitIntervalMs { get; set; }

    public List<ProducerSettings> Producers { get; set; } = [];

    public List<ConsumerSettings> Consumers { get; set; } = [];

    public ConsumerDefaults ConsumerDefaults { get; init; } = new();

    public ProducerDefaults ProducerDefaults { get; init; } = new();

    public TimeSpan DeadLetterFlushTimeout { get; set; } = TimeSpan.FromSeconds(10);

    public KafkaConsumerMonitoringSettings Monitoring { get; set; } = new();
}
