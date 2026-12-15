namespace Infrastructure.Messaging.Kafka;

/// <summary>
/// Creates fresh Kafka event consumers for supervised lifecycle recovery.
/// </summary>
public interface IEventConsumerFactory
{
    /// <summary>
    /// Gets the configured consumer name.
    /// </summary>
    string Name { get; }

    /// <summary>
    /// Creates a new consumer instance.
    /// </summary>
    /// <returns>A fresh event consumer instance.</returns>
    IEventConsumer CreateConsumer();
}
