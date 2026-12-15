using Infrastructure.Messaging.Idempotency.Abstractions;
using Infrastructure.Messaging.Serialization;
using SerializationValidationException = Infrastructure.Messaging.Serialization.ValidationException;

namespace Infrastructure.Messaging.Kafka;

/// <summary>
/// Default implementation that maps exceptions to consumer failure categories.
/// </summary>
public sealed class ConsumerFailureClassifier : IConsumerFailureClassifier
{
    public ConsumerFailure Classify(Exception exception)
    {
        ArgumentNullException.ThrowIfNull(exception);

        return exception switch
        {
            UnknownSchemaException => new ConsumerFailure(ConsumerFailureCategory.UnknownSchema, false),
            CodecNotSupportedException => new ConsumerFailure(ConsumerFailureCategory.CodecMismatch, false),
            DecodeException => new ConsumerFailure(ConsumerFailureCategory.Decode, false),
            FluentValidation.ValidationException => new ConsumerFailure(ConsumerFailureCategory.Validation, false),
            SerializationValidationException => new ConsumerFailure(ConsumerFailureCategory.Validation, false),
            IdempotencyKeyResolutionException => new ConsumerFailure(ConsumerFailureCategory.Validation, false),
            IdempotencyStoreException => new ConsumerFailure(ConsumerFailureCategory.IdempotencyStoreUnavailable, false),
            RetryAttemptStoreException => new ConsumerFailure(ConsumerFailureCategory.RetryAttemptStoreUnavailable, false),
            Infrastructure.Messaging.Abstraction.TransientEventProcessingException =>
                new ConsumerFailure(ConsumerFailureCategory.TransientInfrastructure, true),
            ConsumeException consumeException when consumeException.Error.IsError && !consumeException.Error.IsFatal
                => new ConsumerFailure(ConsumerFailureCategory.TransientInfrastructure, true),
            KafkaException kafkaException when kafkaException.Error.IsError && !kafkaException.Error.IsFatal
                => new ConsumerFailure(ConsumerFailureCategory.TransientInfrastructure, true),
            HttpRequestException => new ConsumerFailure(ConsumerFailureCategory.TransientInfrastructure, true),
            TaskCanceledException => new ConsumerFailure(ConsumerFailureCategory.TransientInfrastructure, true),
            TimeoutException => new ConsumerFailure(ConsumerFailureCategory.TransientInfrastructure, true),
            _ => new ConsumerFailure(ConsumerFailureCategory.Handler, false)
        };
    }
}
