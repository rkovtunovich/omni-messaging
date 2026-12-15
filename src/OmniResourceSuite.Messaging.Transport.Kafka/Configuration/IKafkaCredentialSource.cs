namespace Infrastructure.Messaging.Kafka.Configuration;

/// <summary>Resolves an opaque SASL credential reference supplied by the host.</summary>
public interface IKafkaCredentialSource
{
    /// <summary>Returns the referenced value, or null when it is unavailable. Honor cancellation during lookup.</summary>
    Task<string?> ResolveAsync(string reference, CancellationToken cancellationToken);
}
