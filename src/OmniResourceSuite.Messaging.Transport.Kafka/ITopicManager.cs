namespace Infrastructure.Messaging.Kafka;

/// <summary>
/// Ensures Kafka topics required by the application exist.
/// </summary>
public interface ITopicManager
{
    /// <summary>
    /// Creates missing topics according to configured defaults.
    /// </summary>
    /// <param name="cancellationToken">Cancellation token used to abort the operation.</param>
    Task EnsureTopicsCreatedAsync(CancellationToken cancellationToken = default);
}
