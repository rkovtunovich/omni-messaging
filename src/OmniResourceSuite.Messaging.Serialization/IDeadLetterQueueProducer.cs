namespace Infrastructure.Messaging.Serialization;

/// <summary>
/// Produces dead-letter records so failed or unknown events can be inspected or retried outside the main pipeline.
/// </summary>
/// <remarks>
/// Implementations should be thread-safe, resilient to broker outages, and honor cancellation requests.
/// </remarks>
public interface IDeadLetterQueueProducer
{
    /// <summary>
    /// Publishes a dead-letter record containing transport metadata and the optionally included raw payload.
    /// </summary>
    /// <param name="record">The dead-letter record describing the original event and the reason it was dead-lettered.</param>
    /// <param name="ct">A token used to observe cancellation.</param>
    /// <returns>A task that completes when the record has been durably published to the dead-letter sink.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="record"/> is <see langword="null"/>.</exception>
    /// <exception cref="OperationCanceledException">Thrown when the operation is canceled via <paramref name="ct"/>.</exception>
    Task ProduceAsync(DeadLetterRecord record, CancellationToken ct);
}
