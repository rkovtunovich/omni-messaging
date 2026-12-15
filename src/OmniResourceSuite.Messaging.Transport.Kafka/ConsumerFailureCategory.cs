namespace Infrastructure.Messaging.Kafka;

public enum ConsumerFailureCategory
{
    UnknownSchema,
    CodecMismatch,
    Decode,
    Validation,
    Handler,
    TransientInfrastructure,
    IdempotencyStoreUnavailable,
    RetryAttemptStoreUnavailable
}
