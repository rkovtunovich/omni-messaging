using System.Text.Json.Nodes;

namespace OmniResourceSuite.Messaging.CodeGen;

public sealed record AsyncApiDocumentModel(
    string? DefaultContentType,
    OmniHeaderNames HeaderNames,
    IReadOnlyDictionary<string, AsyncApiChannel> Channels,
    IReadOnlyDictionary<string, AsyncApiMessage> Messages,
    IReadOnlyDictionary<string, AsyncApiSchema> Schemas,
    IReadOnlyDictionary<string, AsyncApiTopicMapping> TopicMappings,
    RecoveryContract Recovery);

public sealed record AsyncApiChannel(
    string Name,
    string TopicName,
    string? Context,
    IReadOnlyCollection<string> MessageReferences,
    int? Partitions,
    short? Replicas,
    KafkaTopicConfiguration? TopicConfiguration,
    bool IsSensitive,
    bool IsRecoveryValidationRoute,
    ConsumerIdempotencyRequirement ConsumerIdempotency,
    string? IdempotencyKey,
    PartitionKeyPolicy PartitionKeyPolicy);

public sealed record AsyncApiMessage(
    string Name,
    string? SchemaId,
    string? PayloadSchemaReference,
    string? PayloadSchemaName,
    string? ContentType,
    IReadOnlyCollection<string> SupportedContentTypes,
    int? SchemaVersion);

public sealed record AsyncApiSchema(
    string Name,
    JsonObject Schema,
    string? BoundedContext,
    IReadOnlyDictionary<string, int> FieldIds,
    ProtobufSchemaMetadata? ProtobufMetadata = null);

public sealed record ProtobufSchemaMetadata(
    string? BaseSchemaName,
    int? SubtypeFieldNumber,
    IReadOnlyCollection<ProtobufEnumDefaultMetadata> EnumDefaults);

public sealed record ProtobufEnumDefaultMetadata(
    int FieldNumber,
    string EnumSchemaName,
    int Value,
    bool IsInline = false);

public sealed record AsyncApiTopicMapping(
    string ChannelName,
    string TopicName,
    string PayloadSchemaName,
    string DiscriminatorProperty,
    Dictionary<string, string> SchemaMappings);

public sealed record SchemaPlan(
    string Name,
    JsonObject Schema,
    IReadOnlyCollection<string> Dependencies,
    bool IsPrimary,
    bool IsExternal,
    IReadOnlyDictionary<string, int> FieldIds)
{
    internal string? ValidatorContextNamespace { get; init; }

    internal string? ExternalNamespace
    {
        get
        {
            if (Schema["x-csharp-type"] is not JsonValue value || !value.TryGetValue<string>(out var typeName))
                return null;

            var lastDot = typeName.LastIndexOf('.');
            return lastDot > 0 ? typeName[..lastDot] : null;
        }
    }
}

public sealed record ContextPlan(
    string ContextName,
    string Namespace,
    IReadOnlyCollection<string> Topics,
    IReadOnlyDictionary<string, TopicPlan> TopicPlans,
    IReadOnlyCollection<string> MessageNames,
    IReadOnlyDictionary<string, IReadOnlyCollection<string>> TopicMessages,
    IReadOnlyDictionary<string, AsyncApiTopicMapping> TopicMappings,
    IReadOnlyDictionary<string, ChannelContentTypePlan> ChannelContentTypes,
    IReadOnlyCollection<MessagePlan> Messages,
    IReadOnlyCollection<SchemaPlan> Schemas);

public sealed record GenerationPlan(
    string RootNamespace,
    string PackageName,
    string CatalogModuleName,
    string CatalogRegistrationMethodName,
    string? DefaultContentType,
    OmniHeaderNames HeaderNames,
    IReadOnlyDictionary<string, string> SchemaToTopicMap,
    IReadOnlyCollection<EventRoutePlan> EventRoutes,
    IReadOnlyCollection<ContextPlan> Contexts,
    IReadOnlyCollection<ProtobufContractMetadataPlan> ProtobufContracts,
    RecoveryContract Recovery);

public sealed record ProtobufContractMetadataPlan(
    string ContractTypeName,
    IReadOnlyCollection<ProtobufSubtypeMetadataPlan> Subtypes,
    IReadOnlyCollection<ProtobufMemberDefaultMetadataPlan> MemberDefaults);

public sealed record ProtobufSubtypeMetadataPlan(
    int FieldNumber,
    string DerivedTypeName);

public sealed record ProtobufMemberDefaultMetadataPlan(
    int FieldNumber,
    string EnumTypeName,
    int Value);

public sealed record EventRoutePlan(
    string Route,
    string Destination,
    string DefaultContentType,
    IReadOnlyCollection<string> AllowedContentTypes,
    bool IsSensitive,
    bool RequiresConsumerIdempotency,
    string? IdempotencyKey,
    PartitionKeyPolicy PartitionKeyPolicy,
    IReadOnlyCollection<string> SchemaIds);

public sealed record ChannelContentTypePlan(
    string DefaultContentType,
    IReadOnlyCollection<string> AllowedContentTypes);

public sealed record MessagePlan(
    string Name,
    string? SchemaId,
    string TypeName,
    string DefaultContentType,
    IReadOnlyCollection<string> SupportedContentTypes,
    int SchemaVersion);

public sealed record TopicPlan(
    string Topic,
    string DefaultContentType,
    IReadOnlyCollection<string> AllowedContentTypes,
    bool IsSensitive,
    bool RequiresConsumerIdempotency,
    string? IdempotencyKey,
    PartitionKeyPolicy PartitionKeyPolicy,
    int? Partitions,
    short? Replicas,
    KafkaTopicConfiguration? TopicConfiguration,
    RecoveryTopicPolicy Recovery);

public sealed record PartitionKeyPolicy(
    PartitionKeyPolicyMode Mode,
    string? Property);

public enum PartitionKeyPolicyMode
{
    None = 0,
    ByProperty = 1
}

public sealed record OmniHeaderNames(
    string ContentType,
    string SchemaId,
    string SchemaVersion);

public sealed record KafkaTopicConfiguration(
    IReadOnlyDictionary<string, string> Properties);

public enum ConsumerIdempotencyRequirement
{
    None = 0,
    Optional = 1,
    Required = 2
}

public sealed record RecoveryContract(
    IReadOnlyDictionary<string, OutboxOwnerDefinition> OutboxOwners,
    IReadOnlyDictionary<string, RecoveryTopicPolicy> Topics,
    IReadOnlyCollection<RetiredOutboxProducerDisposition> RetiredOutboxProducerDispositions);

public sealed record OutboxOwnerDefinition(
    string OwnerKey,
    string DbContext,
    string MarkerType);

public sealed record RetiredOutboxProducerDisposition(
    string Topic,
    string OutboxOwnerKey,
    string Disposition,
    string Reason);

public sealed record RecoveryTopicPolicy(
    string RecoveryClass,
    string SourceMechanism,
    string DlqPolicy,
    bool ExternalArchiveRequired,
    string OffsetStrategy,
    string ReplayWindow,
    string ObjectiveReference,
    IReadOnlyList<string> OutboxProducers,
    RecoveryValidationRoute? ValidationRoute,
    RecoveryArchiveVerifierPolicy? ArchiveVerifier,
    RecoveryEscrowPolicy? Escrow);

public sealed record RecoveryValidationRoute(
    string Mode,
    string Destination,
    IReadOnlyList<string> AcceptedSchemaIds,
    string? ProducerIdentity,
    string? ConsumerIdentity,
    string? ConsumerGroupPolicy,
    string? ReplayDlqTopic);

public sealed record RecoveryArchiveVerifierPolicy(
    string CallerKey,
    string Topic,
    string PrefixTemplate,
    string Audience,
    string Scope,
    string KubernetesServiceAccountKey);

public sealed record RecoveryEscrowPolicy(
    string ConsumerKey,
    string KeyReference,
    string KeyVersion,
    string Retention,
    string ReconciliationWorker,
    int HardRowLimit,
    long HardEncryptedByteLimit,
    decimal WarningUtilization);
