using System.Text.Json;
using System.Text.Json.Serialization;

namespace OmniResourceSuite.Messaging.CodeGen;

public sealed class KafkaProvisioningManifestGenerator
{
    private static readonly JsonSerializerOptions SerializerOptions = new()
    {
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        WriteIndented = true,
    };

    public async Task EmitAsync(
        GenerationPlan plan,
        string outputDirectory,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(plan);
        ArgumentException.ThrowIfNullOrWhiteSpace(outputDirectory);

        Directory.CreateDirectory(outputDirectory);

        var manifest = BuildManifest(plan);
        var filePath = Path.Combine(outputDirectory, "KafkaProvisioningManifest.g.json");
        var json = JsonSerializer.Serialize(manifest, SerializerOptions);

        await GeneratedFileWriter.WriteAsync(filePath, json + "\n", cancellationToken);
    }

    internal static KafkaProvisioningManifest BuildManifest(GenerationPlan plan)
    {
        ArgumentNullException.ThrowIfNull(plan);

        var topicRows = new List<KafkaProvisioningManifestTopic>();
        var schemaIdsByTopic = plan.SchemaToTopicMap
            .GroupBy(pair => pair.Value, pair => pair.Key, StringComparer.Ordinal)
            .ToDictionary(
                group => group.Key,
                group => (IReadOnlyList<string>)group.OrderBy(schemaId => schemaId, StringComparer.Ordinal).ToArray(),
                StringComparer.Ordinal);

        foreach (var topic in BuildTopicDescriptors(plan).OrderBy(pair => pair.Key, StringComparer.Ordinal))
        {
            var schemaIds = schemaIdsByTopic.TryGetValue(topic.Key, out var mappedSchemaIds)
                ? mappedSchemaIds
                : [];

            topicRows.Add(CreateTopicRow(
                topic.Value.ContextName,
                topic.Value.Descriptor,
                schemaIds,
                topic.Value.MessageNames));
        }

        return new KafkaProvisioningManifest(
            SchemaVersion: 2,
            Source: "AsyncAPI generated TopicCatalog",
            OutboxOwners: plan.Recovery.OutboxOwners.Values
                .OrderBy(owner => owner.OwnerKey, StringComparer.Ordinal)
                .Select(owner => new KafkaProvisioningManifestOutboxOwner(
                    owner.OwnerKey,
                    owner.DbContext,
                    owner.MarkerType,
                    plan.Recovery.Topics
                        .Where(pair => pair.Value.OutboxProducers.Contains(owner.OwnerKey, StringComparer.Ordinal))
                        .Select(pair => pair.Key)
                        .Order(StringComparer.Ordinal)
                        .ToArray()))
                .ToArray(),
            RetiredOutboxProducerDispositions: plan.Recovery.RetiredOutboxProducerDispositions
                .OrderBy(disposition => disposition.Topic, StringComparer.Ordinal)
                .ThenBy(disposition => disposition.OutboxOwnerKey, StringComparer.Ordinal)
                .Select(disposition => new KafkaProvisioningManifestRetiredOutboxProducerDisposition(
                    disposition.Topic,
                    disposition.OutboxOwnerKey,
                    disposition.Disposition,
                    disposition.Reason))
                .ToArray(),
            Topics: topicRows
                .OrderBy(topic => topic.Topic, StringComparer.Ordinal)
                .ToArray());
    }

    private static IReadOnlyDictionary<string, PhysicalTopicPlan> BuildTopicDescriptors(GenerationPlan plan)
    {
        var descriptors = PhysicalTopicPlanComposer.Compose(plan)
            .ToDictionary(topic => topic.Descriptor.Topic, StringComparer.Ordinal);

        foreach (var topic in descriptors.Values.ToArray())
        {
            var descriptor = topic.Descriptor;
            if (descriptor.Topic.EndsWith(".dlq", StringComparison.Ordinal))
                continue;

            var deadLetterTopic = $"{descriptor.Topic}.dlq";
            descriptors.TryAdd(
                deadLetterTopic,
                new PhysicalTopicPlan(topic.ContextName, CreateDeadLetterDescriptor(descriptor), []));
        }

        return descriptors;
    }

    private static TopicPlan CreateDeadLetterDescriptor(TopicPlan descriptor)
    {
        var deadLetterTopic = $"{descriptor.Topic}.dlq";
        var partitions = descriptor.Partitions ?? 1;

        return descriptor with
        {
            Topic = deadLetterTopic,
            Partitions = partitions,
            RequiresConsumerIdempotency = false,
            IdempotencyKey = null,
            PartitionKeyPolicy = new PartitionKeyPolicy(PartitionKeyPolicyMode.None, null),
            TopicConfiguration = new KafkaTopicConfiguration(new Dictionary<string, string>(StringComparer.Ordinal)
            {
                ["cleanup.policy"] = "delete",
                ["retention.ms"] = "2592000000",
            }),
        };
    }

    private static KafkaProvisioningManifestTopic CreateTopicRow(
        string context,
        TopicPlan descriptor,
        IReadOnlyList<string> schemaIds,
        IReadOnlyList<string> messageNames)
    {
        var topicConfiguration = descriptor.TopicConfiguration?.Properties
            .OrderBy(pair => pair.Key, StringComparer.Ordinal)
            .ToDictionary(pair => pair.Key, pair => pair.Value, StringComparer.Ordinal);

        return new KafkaProvisioningManifestTopic(
            Context: context,
            Topic: descriptor.Topic,
            SchemaIds: schemaIds,
            MessageNames: messageNames,
            DefaultContentType: descriptor.DefaultContentType,
            AllowedContentTypes: descriptor.AllowedContentTypes
                .OrderBy(contentType => contentType, StringComparer.Ordinal)
                .ToArray(),
            IsSensitive: descriptor.IsSensitive,
            RequiresConsumerIdempotency: descriptor.RequiresConsumerIdempotency,
            IdempotencyKey: descriptor.IdempotencyKey,
            PartitionKey: new KafkaProvisioningManifestPartitionKey(
                descriptor.PartitionKeyPolicy.Mode.ToString(),
                descriptor.PartitionKeyPolicy.Property),
            Partitions: descriptor.Partitions,
            Replicas: descriptor.Replicas,
            TopicConfiguration: topicConfiguration,
            DlqTopic: descriptor.Topic.EndsWith(".dlq", StringComparison.Ordinal)
                ? descriptor.Topic
                : $"{descriptor.Topic}.dlq",
            Recovery: CreateRecoveryRow(descriptor.Recovery));
    }

    private static KafkaProvisioningManifestRecovery CreateRecoveryRow(RecoveryTopicPolicy recovery)
    {
        return new KafkaProvisioningManifestRecovery(
            recovery.RecoveryClass,
            recovery.SourceMechanism,
            recovery.DlqPolicy,
            recovery.ExternalArchiveRequired,
            recovery.OffsetStrategy,
            recovery.ReplayWindow,
            recovery.ObjectiveReference,
            recovery.OutboxProducers,
            recovery.ValidationRoute is null
                ? null
                : new KafkaProvisioningManifestValidationRoute(
                    recovery.ValidationRoute.Mode,
                    recovery.ValidationRoute.Destination,
                    recovery.ValidationRoute.AcceptedSchemaIds,
                    recovery.ValidationRoute.ProducerIdentity,
                    recovery.ValidationRoute.ConsumerIdentity,
                    recovery.ValidationRoute.ConsumerGroupPolicy,
                    recovery.ValidationRoute.ReplayDlqTopic),
            recovery.ArchiveVerifier is null
                ? null
                : new KafkaProvisioningManifestArchiveVerifier(
                    recovery.ArchiveVerifier.CallerKey,
                    recovery.ArchiveVerifier.Topic,
                    recovery.ArchiveVerifier.PrefixTemplate,
                    recovery.ArchiveVerifier.Audience,
                    recovery.ArchiveVerifier.Scope,
                    recovery.ArchiveVerifier.KubernetesServiceAccountKey),
            recovery.Escrow is null
                ? null
                : new KafkaProvisioningManifestEscrow(
                    recovery.Escrow.ConsumerKey,
                    recovery.Escrow.KeyReference,
                    recovery.Escrow.KeyVersion,
                    recovery.Escrow.Retention,
                    recovery.Escrow.ReconciliationWorker,
                    recovery.Escrow.HardRowLimit,
                    recovery.Escrow.HardEncryptedByteLimit,
                    recovery.Escrow.WarningUtilization));
    }
}

public sealed record KafkaProvisioningManifest(
    int SchemaVersion,
    string Source,
    IReadOnlyList<KafkaProvisioningManifestOutboxOwner> OutboxOwners,
    IReadOnlyList<KafkaProvisioningManifestRetiredOutboxProducerDisposition> RetiredOutboxProducerDispositions,
    IReadOnlyList<KafkaProvisioningManifestTopic> Topics);

public sealed record KafkaProvisioningManifestTopic(
    string Context,
    string Topic,
    IReadOnlyList<string> SchemaIds,
    IReadOnlyList<string> MessageNames,
    string DefaultContentType,
    IReadOnlyList<string> AllowedContentTypes,
    bool IsSensitive,
    bool RequiresConsumerIdempotency,
    string? IdempotencyKey,
    KafkaProvisioningManifestPartitionKey PartitionKey,
    int? Partitions,
    short? Replicas,
    IReadOnlyDictionary<string, string>? TopicConfiguration,
    string DlqTopic,
    KafkaProvisioningManifestRecovery Recovery);

public sealed record KafkaProvisioningManifestPartitionKey(
    string Mode,
    string? Property);

public sealed record KafkaProvisioningManifestOutboxOwner(
    string OwnerKey,
    string DbContext,
    string MarkerType,
    IReadOnlyList<string> Topics);

public sealed record KafkaProvisioningManifestRetiredOutboxProducerDisposition(
    string Topic,
    string OutboxOwnerKey,
    string Disposition,
    string Reason);

public sealed record KafkaProvisioningManifestRecovery(
    string RecoveryClass,
    string SourceMechanism,
    string DlqPolicy,
    bool ExternalArchiveRequired,
    string OffsetStrategy,
    string ReplayWindow,
    string ObjectiveReference,
    IReadOnlyList<string> OutboxProducers,
    KafkaProvisioningManifestValidationRoute? ValidationRoute,
    KafkaProvisioningManifestArchiveVerifier? ArchiveVerifier,
    KafkaProvisioningManifestEscrow? Escrow);

public sealed record KafkaProvisioningManifestValidationRoute(
    string Mode,
    string Destination,
    IReadOnlyList<string> AcceptedSchemaIds,
    string? ProducerIdentity,
    string? ConsumerIdentity,
    string? ConsumerGroupPolicy,
    string? ReplayDlqTopic);

public sealed record KafkaProvisioningManifestArchiveVerifier(
    string CallerKey,
    string Topic,
    string PrefixTemplate,
    string Audience,
    string Scope,
    string KubernetesServiceAccountKey);

public sealed record KafkaProvisioningManifestEscrow(
    string ConsumerKey,
    string KeyReference,
    string KeyVersion,
    string Retention,
    string ReconciliationWorker,
    int HardRowLimit,
    long HardEncryptedByteLimit,
    decimal WarningUtilization);
