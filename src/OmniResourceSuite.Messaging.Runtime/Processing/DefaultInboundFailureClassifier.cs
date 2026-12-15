namespace Infrastructure.Messaging.Runtime.Processing;

public sealed class DefaultInboundFailureClassifier : IInboundFailureClassifier
{
    public InboundFailureClassification Classify(Exception exception)
    {
        ArgumentNullException.ThrowIfNull(exception);

        return exception switch
        {
            IdempotencyStoreException => InboundFailureClassification.Halt("idempotency-store-unavailable"),
            RetryAttemptStoreException => InboundFailureClassification.Halt("retry-store-unavailable"),
            TransientEventProcessingException => InboundFailureClassification.Retryable("transient-infrastructure"),
            HttpRequestException => InboundFailureClassification.Retryable("transient-infrastructure"),
            TaskCanceledException => InboundFailureClassification.Retryable("transient-infrastructure"),
            TimeoutException => InboundFailureClassification.Retryable("transient-infrastructure"),
            _ => InboundFailureClassification.DeadLetter("processing")
        };
    }
}
