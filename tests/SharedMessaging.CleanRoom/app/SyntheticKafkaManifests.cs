using System.Collections.ObjectModel;
using Infrastructure.Messaging.Kafka;

internal sealed class SyntheticKafkaManifests : IKafkaTransportManifest, IKafkaRecoveryManifest
{
    private static readonly KafkaTopicConfiguration TopicConfiguration = new(
        new ReadOnlyDictionary<string, string>(
            new Dictionary<string, string>(StringComparer.Ordinal)
            {
                ["cleanup.policy"] = "delete",
                ["retention.ms"] = "86400000"
            }));

    private static readonly RecoveryTopicDescriptor Recovery = new(
        "CleanRoom",
        "SyntheticFixture",
        DlqRecoveryPolicy.DL,
        false,
        "FixtureOnly",
        "P1D",
        ObjectiveReference: "After a restart, acknowledge completed widget events without running the handler again.",
        [],
        null,
        null,
        null);

    public IReadOnlyDictionary<string, KafkaTopicBindingDescriptor> Topics { get; } =
        new ReadOnlyDictionary<string, KafkaTopicBindingDescriptor>(
            new Dictionary<string, KafkaTopicBindingDescriptor>(StringComparer.Ordinal)
            {
                [CleanRoomContractSupport.Destination] = new(
                    CleanRoomContractSupport.Destination,
                    1,
                    1,
                    TopicConfiguration),
                [CleanRoomContractSupport.DeadLetterDestination] = new(
                    CleanRoomContractSupport.DeadLetterDestination,
                    1,
                    1,
                    TopicConfiguration)
            });

    public IReadOnlyDictionary<string, string> SchemaDestinations { get; } =
        new ReadOnlyDictionary<string, string>(
            new Dictionary<string, string>(StringComparer.Ordinal)
            {
                [CleanRoomContractSupport.ContractId] = CleanRoomContractSupport.Destination
            });

    IReadOnlyDictionary<string, KafkaRecoveryPolicyDescriptor> IKafkaRecoveryManifest.Topics =>
        RecoveryTopics;

    private IReadOnlyDictionary<string, KafkaRecoveryPolicyDescriptor> RecoveryTopics { get; } =
        new ReadOnlyDictionary<string, KafkaRecoveryPolicyDescriptor>(
            new Dictionary<string, KafkaRecoveryPolicyDescriptor>(StringComparer.Ordinal)
            {
                [CleanRoomContractSupport.Destination] = new(
                    CleanRoomContractSupport.Destination,
                    CleanRoomContractSupport.DeadLetterDestination,
                    false,
                    Recovery),
                [CleanRoomContractSupport.DeadLetterDestination] = new(
                    CleanRoomContractSupport.DeadLetterDestination,
                    CleanRoomContractSupport.DeadLetterDestination,
                    false,
                    Recovery)
            });
}
