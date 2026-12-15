namespace Infrastructure.Messaging.Kafka;

/// <summary>
/// Default failure policy that determines when to retry, skip, or dead-letter events.
/// </summary>
public sealed class ConsumerFailurePolicy(
    ILogger<ConsumerFailurePolicy> logger,
    EventEnvelopeProfile envelopeProfile) : IConsumerFailurePolicy
{
    public Task<ConsumerFailureAction> DecideAsync(ConsumerFailureContext context, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(context);

        var retryBudgetRemaining = context.Failure.Category is ConsumerFailureCategory.TransientInfrastructure
            && context.Attempt < context.MaxProcessingAttempts;

        var action = context.Failure.Category switch
        {
            ConsumerFailureCategory.TransientInfrastructure when retryBudgetRemaining => ConsumerFailureAction.Retry,
            ConsumerFailureCategory.TransientInfrastructure => ConsumerFailureAction.DeadLetter,
            ConsumerFailureCategory.UnknownSchema => ConsumerFailureAction.DeadLetter,
            ConsumerFailureCategory.CodecMismatch => ConsumerFailureAction.DeadLetter,
            ConsumerFailureCategory.Decode => ConsumerFailureAction.DeadLetter,
            ConsumerFailureCategory.Validation => ConsumerFailureAction.DeadLetter,
            ConsumerFailureCategory.Handler => ConsumerFailureAction.DeadLetter,
            ConsumerFailureCategory.IdempotencyStoreUnavailable => ConsumerFailureAction.Halt,
            ConsumerFailureCategory.RetryAttemptStoreUnavailable => ConsumerFailureAction.Halt,
            _ => ConsumerFailureAction.Halt
        };

        var logLevel = action is ConsumerFailureAction.Retry ? LogLevel.Warning : LogLevel.Error;

        var schemaId = context.Headers.GetValue(envelopeProfile.Headers.SchemaId) ?? "<unknown>";
        var schemaVersion = context.Headers.GetValue(envelopeProfile.Headers.SchemaVersion) ?? "<unknown>";
        var contentType = context.Headers.GetValue(envelopeProfile.Headers.ContentType) ?? "<unknown>";

        logger.Log(
            logLevel,
            context.Exception,
            "Kafka consumer failure [{Consumer}] on {Topic} partition {Partition} offset {Offset} (schemaId: {SchemaId}, schemaVersion: {SchemaVersion}, contentType: {ContentType}) category: {Category}; attempt {Attempt}/{MaxProcessingAttempts}; action: {Action}",
            context.ConsumerName,
            context.Topic,
            context.Partition,
            context.Offset,
            schemaId,
            schemaVersion,
            contentType,
            context.Failure.Category,
            context.Attempt,
            context.MaxProcessingAttempts,
            action);

        return Task.FromResult(action);
    }
}
