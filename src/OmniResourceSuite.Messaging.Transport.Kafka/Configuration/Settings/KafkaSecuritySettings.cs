namespace Infrastructure.Messaging.Kafka.Configuration.Settings;

/// <summary>
/// Security-related settings for Kafka client connections.
/// </summary>
public class KafkaSecuritySettings
{
    public bool UseTls { get; init; } = true;

    public bool UseSasl { get; init; } = true;

    /// <summary>
    /// Enable only for local/test environments where the broker is plaintext-only (e.g., Redpanda testcontainers).
    /// Defaults to false to enforce TLS in all real environments.
    /// </summary>
    public bool AllowPlaintext { get; init; }

    public SaslMechanism SaslMechanism { get; init; } = SaslMechanism.ScramSha256;

    public string? SaslUsername { get; init; }

    public string? SaslPassword { get; init; }

    public string? SaslUsernameSecret { get; init; }

    public string? SaslPasswordSecret { get; init; }

    public string? SslCaLocation { get; init; }
}
