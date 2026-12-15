namespace Infrastructure.Messaging.Kafka;

/// <summary>
/// Determines how the consumer should respond to processing failures.
/// </summary>
public interface IConsumerFailurePolicy
{
    /// <summary>
    /// Decides the next action to take for a failed message.
    /// </summary>
    /// <param name="context">Context describing the failure.</param>
    /// <param name="ct">Cancellation token used to abort the decision.</param>
    /// <returns>The failure action to take.</returns>
    Task<ConsumerFailureAction> DecideAsync(ConsumerFailureContext context, CancellationToken ct);
}
