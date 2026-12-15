namespace Infrastructure.Messaging.Kafka;

/// <summary>
/// Classifies Kafka consume failures into retryable or fatal categories.
/// </summary>
public interface IConsumerFailureClassifier
{
    /// <summary>
    /// Determines the failure classification for the supplied exception.
    /// </summary>
    /// <param name="exception">The exception raised while consuming.</param>
    /// <returns>The classified failure details.</returns>
    ConsumerFailure Classify(Exception exception);
}
