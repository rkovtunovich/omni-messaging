namespace Infrastructure.Messaging.Kafka;

public sealed record KafkaTopicConfiguration(
    IReadOnlyDictionary<string, string> Properties);

public enum DlqRecoveryPolicy
{
    D0 = 0,
    DL = 1,
    DX = 2
}

public sealed record RecoveryValidationRouteDescriptor(
    string Mode,
    string Destination,
    IReadOnlyList<string> AcceptedSchemaIds,
    string? ProducerIdentity,
    string? ConsumerIdentity,
    string? ConsumerGroupPolicy,
    string? ReplayDlqTopic);

public sealed record RecoveryArchiveVerifierDescriptor(
    string CallerKey,
    string Topic,
    string PrefixTemplate,
    string Audience,
    string Scope,
    string KubernetesServiceAccountKey);

public sealed record RecoveryEscrowDescriptor(
    string ConsumerKey,
    string KeyReference,
    string KeyVersion,
    string Retention,
    string ReconciliationWorker,
    int HardRowLimit,
    long HardEncryptedByteLimit,
    decimal WarningUtilization);

public sealed record RecoveryTopicDescriptor(
    string RecoveryClass,
    string SourceMechanism,
    DlqRecoveryPolicy DlqPolicy,
    bool ExternalArchiveRequired,
    string OffsetStrategy,
    string ReplayWindow,
    string ObjectiveReference,
    IReadOnlyList<string> OutboxProducers,
    RecoveryValidationRouteDescriptor? ValidationRoute,
    RecoveryArchiveVerifierDescriptor? ArchiveVerifier,
    RecoveryEscrowDescriptor? Escrow)
{
    public static RecoveryTopicDescriptor Unspecified { get; } = new(
        "Unspecified",
        "Unspecified",
        DlqRecoveryPolicy.DX,
        false,
        "Blocked",
        "Unspecified",
        "Unspecified",
        [],
        null,
        null,
        null);
}
