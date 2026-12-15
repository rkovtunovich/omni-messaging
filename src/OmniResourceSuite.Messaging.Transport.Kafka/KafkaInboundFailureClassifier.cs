namespace Infrastructure.Messaging.Kafka;

public sealed class KafkaInboundFailureClassifier(
    IConsumerFailureClassifier classifier) : IInboundFailureClassifier
{
    public InboundFailureClassification Classify(Exception exception)
    {
        var failure = classifier.Classify(exception);

        return failure.Category switch
        {
            ConsumerFailureCategory.TransientInfrastructure =>
                InboundFailureClassification.Retryable("transient-infrastructure"),
            ConsumerFailureCategory.IdempotencyStoreUnavailable =>
                InboundFailureClassification.Halt("idempotency-store-unavailable"),
            ConsumerFailureCategory.RetryAttemptStoreUnavailable =>
                InboundFailureClassification.Halt("retry-store-unavailable"),
            ConsumerFailureCategory.UnknownSchema => InboundFailureClassification.DeadLetter("unknown-schema"),
            ConsumerFailureCategory.CodecMismatch => InboundFailureClassification.DeadLetter("codec-mismatch"),
            ConsumerFailureCategory.Decode => InboundFailureClassification.DeadLetter("decode"),
            ConsumerFailureCategory.Validation => InboundFailureClassification.DeadLetter("validation"),
            _ => InboundFailureClassification.DeadLetter("handler")
        };
    }
}
