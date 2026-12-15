namespace Infrastructure.Messaging.Outbox;

/// <summary>
/// Classifies publisher exceptions so the outbox can distinguish retryable dependency failures from poison messages.
/// </summary>
public interface IOutboxPublishFailureClassifier
{
    OutboxPublishFailure Classify(Exception exception);
}
