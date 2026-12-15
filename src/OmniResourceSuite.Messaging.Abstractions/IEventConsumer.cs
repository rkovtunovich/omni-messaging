namespace Infrastructure.Messaging.Abstraction;

/// <summary>
/// Represents a long-running consumer that reads events from a messaging transport.
/// </summary>
/// <remarks>
/// Implementations should be thread-safe and return a task that completes when consumption stops.
/// </remarks>
public interface IEventConsumer
{
    /// <summary>
    /// Starts consuming events until cancellation is requested or a fatal error occurs.
    /// </summary>
    /// <param name="cancellationToken">Token used to signal shutdown.</param>
    /// <returns>A task that completes when the consumer loop ends.</returns>
    /// <exception cref="OperationCanceledException">Thrown when cancellation is requested via <paramref name="cancellationToken"/>.</exception>
    public Task StartConsumingAsync(CancellationToken cancellationToken);
}
