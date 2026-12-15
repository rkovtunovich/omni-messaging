namespace Infrastructure.Messaging.Kafka;

/// <summary>
/// Provides metric constants for Kafka messaging instrumentation.
/// </summary>
public static class KafkaMetrics
{
    public const string MeterName = "Infrastructure.Messaging.Kafka";
    public const string ConsumerProcessingDuration = "kafka_consumer_processing_duration_ms";
    public const string ConsumerDeadLetters = "kafka_consumer_dlq_total";
    public const string ConsumerLag = "kafka_consumer_lag";
    public const string ProducerPublishes = "kafka_producer_publish_total";
    public const string ConsumerIdempotencyClaims = "kafka_consumer_idempotency_total";
    public const string ConsumerIdempotencyStoreErrors = "kafka_consumer_idempotency_store_errors_total";
    public const string ConsumerRetryAttempts = "kafka_consumer_retry_attempt_total";
    public const string ConsumerClientRetries = "kafka_consumer_client_retries_total";
    public const string ConsumerLifecycleTransitions = "kafka_consumer_lifecycle_transitions_total";
    public const string ConsumerGroupLag = "kafka_consumer_group_lag";
    public const string ConsumerGroupBacklog = "kafka_consumer_group_backlog";
}
