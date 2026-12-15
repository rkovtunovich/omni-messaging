using System.Collections.ObjectModel;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Infrastructure.Messaging.Kafka;

public sealed record KafkaTopicBindingDescriptor(
    string Topic,
    int? Partitions,
    short? Replicas,
    KafkaTopicConfiguration? TopicConfiguration);

public sealed record KafkaRecoveryPolicyDescriptor(
    string Topic,
    string DeadLetterTopic,
    bool IsSensitive,
    RecoveryTopicDescriptor Recovery);

/// <summary>
/// Contributes Kafka-owned physical bindings and topology for one contract package.
/// </summary>
public interface IKafkaTransportManifestModule
{
    string Name { get; }

    IReadOnlyDictionary<string, KafkaTopicBindingDescriptor> Topics { get; }

    IReadOnlyDictionary<string, string> SchemaDestinations { get; }
}

/// <summary>
/// Contributes Kafka recovery policy without exposing it to ordinary route resolution.
/// </summary>
public interface IKafkaRecoveryManifestModule
{
    string Name { get; }

    IReadOnlyDictionary<string, KafkaRecoveryPolicyDescriptor> Topics { get; }
}

public interface IKafkaTransportManifest
{
    IReadOnlyDictionary<string, KafkaTopicBindingDescriptor> Topics { get; }

    IReadOnlyDictionary<string, string> SchemaDestinations { get; }
}

public interface IKafkaRecoveryManifest
{
    IReadOnlyDictionary<string, KafkaRecoveryPolicyDescriptor> Topics { get; }
}

/// <summary>
/// Composes Kafka transport modules deterministically and rejects ambiguous physical bindings.
/// </summary>
public sealed class KafkaTransportManifest : IKafkaTransportManifest
{
    private const int MaximumDiagnosticCount = 20;

    public KafkaTransportManifest(IEnumerable<IKafkaTransportManifestModule> modules)
    {
        ArgumentNullException.ThrowIfNull(modules);

        var diagnostics = new List<string>();
        var topics = new Dictionary<string, KafkaTopicBindingDescriptor>(StringComparer.Ordinal);
        var schemaDestinations = new Dictionary<string, string>(StringComparer.Ordinal);
        var moduleNames = new HashSet<string>(StringComparer.Ordinal);

        foreach (var module in modules.OrderBy(candidate => candidate.Name, StringComparer.Ordinal))
        {
            if (!moduleNames.Add(module.Name))
                AddDiagnostic(diagnostics, $"Kafka transport module name '{module.Name}' is registered more than once.");

            foreach (var (topic, descriptor) in module.Topics.OrderBy(entry => entry.Key, StringComparer.Ordinal))
            {
                if (!string.Equals(topic, descriptor.Topic, StringComparison.Ordinal))
                    AddDiagnostic(
                        diagnostics,
                        $"Kafka topic binding key '{topic}' does not match descriptor topic '{descriptor.Topic}'.");

                if (!topics.TryAdd(topic, KafkaManifestSnapshots.CreateSnapshot(descriptor)))
                    AddDiagnostic(diagnostics, $"Kafka topic binding '{topic}' is contributed more than once.");
            }

            foreach (var (schemaId, destination) in module.SchemaDestinations.OrderBy(entry => entry.Key, StringComparer.Ordinal))
            {
                if (!schemaDestinations.TryAdd(schemaId, destination))
                    AddDiagnostic(diagnostics, $"Kafka schema binding '{schemaId}' is contributed more than once.");
            }
        }

        foreach (var (schemaId, destination) in schemaDestinations)
        {
            if (!topics.ContainsKey(destination))
                AddDiagnostic(diagnostics, $"Kafka schema binding '{schemaId}' references unknown destination '{destination}'.");
        }

        if (diagnostics.Count > 0)
            throw new KafkaManifestException("transport", diagnostics);

        Topics = KafkaManifestSnapshots.AsReadOnly(topics);
        SchemaDestinations = KafkaManifestSnapshots.AsReadOnly(schemaDestinations);
    }

    public IReadOnlyDictionary<string, KafkaTopicBindingDescriptor> Topics { get; }

    public IReadOnlyDictionary<string, string> SchemaDestinations { get; }

    private static void AddDiagnostic(ICollection<string> diagnostics, string diagnostic)
    {
        if (diagnostics.Count < MaximumDiagnosticCount)
            diagnostics.Add(diagnostic);
    }
}

/// <summary>
/// Composes Kafka recovery modules separately from ordinary transport resolution.
/// </summary>
public sealed class KafkaRecoveryManifest : IKafkaRecoveryManifest
{
    private const int MaximumDiagnosticCount = 20;

    public KafkaRecoveryManifest(IEnumerable<IKafkaRecoveryManifestModule> modules)
    {
        ArgumentNullException.ThrowIfNull(modules);

        var diagnostics = new List<string>();
        var topics = new Dictionary<string, KafkaRecoveryPolicyDescriptor>(StringComparer.Ordinal);
        var moduleNames = new HashSet<string>(StringComparer.Ordinal);

        foreach (var module in modules.OrderBy(candidate => candidate.Name, StringComparer.Ordinal))
        {
            if (!moduleNames.Add(module.Name))
                AddDiagnostic(diagnostics, $"Kafka recovery module name '{module.Name}' is registered more than once.");

            foreach (var (topic, descriptor) in module.Topics.OrderBy(entry => entry.Key, StringComparer.Ordinal))
            {
                if (!string.Equals(topic, descriptor.Topic, StringComparison.Ordinal))
                    AddDiagnostic(
                        diagnostics,
                        $"Kafka recovery policy key '{topic}' does not match descriptor topic '{descriptor.Topic}'.");

                if (!topics.TryAdd(topic, KafkaManifestSnapshots.CreateSnapshot(descriptor)))
                    AddDiagnostic(diagnostics, $"Kafka recovery policy for '{topic}' is contributed more than once.");
            }
        }

        if (diagnostics.Count > 0)
            throw new KafkaManifestException("recovery", diagnostics);

        Topics = KafkaManifestSnapshots.AsReadOnly(topics);
    }

    public IReadOnlyDictionary<string, KafkaRecoveryPolicyDescriptor> Topics { get; }

    private static void AddDiagnostic(ICollection<string> diagnostics, string diagnostic)
    {
        if (diagnostics.Count < MaximumDiagnosticCount)
            diagnostics.Add(diagnostic);
    }
}

public sealed class KafkaManifestException(string manifest, IReadOnlyCollection<string> diagnostics)
    : InvalidOperationException(CreateMessage(manifest, diagnostics))
{
    public IReadOnlyCollection<string> Diagnostics { get; } = Array.AsReadOnly([.. diagnostics]);

    private static string CreateMessage(string manifest, IReadOnlyCollection<string> diagnostics) =>
        $"Kafka {manifest} manifest composition failed:{Environment.NewLine}{string.Join(Environment.NewLine, diagnostics.Select(diagnostic => $"- {diagnostic}"))}";
}

internal static class KafkaManifestSnapshots
{
    public static ReadOnlyDictionary<string, TValue> AsReadOnly<TValue>(Dictionary<string, TValue> source) =>
        new(source);

    public static KafkaTopicBindingDescriptor CreateSnapshot(KafkaTopicBindingDescriptor descriptor)
    {
        var topicConfiguration = descriptor.TopicConfiguration;

        return descriptor with
        {
            TopicConfiguration = topicConfiguration is null
                ? null
                : topicConfiguration with
                {
                    Properties = AsReadOnly(
                        new Dictionary<string, string>(topicConfiguration.Properties, StringComparer.Ordinal))
                }
        };
    }

    public static KafkaRecoveryPolicyDescriptor CreateSnapshot(KafkaRecoveryPolicyDescriptor descriptor)
    {
        var recovery = descriptor.Recovery;
        var validationRoute = recovery.ValidationRoute;

        return descriptor with
        {
            Recovery = recovery with
            {
                OutboxProducers = Array.AsReadOnly([.. recovery.OutboxProducers]),
                ValidationRoute = validationRoute is null
                    ? null
                    : validationRoute with
                    {
                        AcceptedSchemaIds = Array.AsReadOnly([.. validationRoute.AcceptedSchemaIds])
                    }
            }
        };
    }
}

public static class KafkaManifestServiceCollectionExtensions
{
    public static IServiceCollection AddKafkaManifestModule<TModule>(this IServiceCollection services)
        where TModule : class, IKafkaTransportManifestModule, IKafkaRecoveryManifestModule
    {
        ArgumentNullException.ThrowIfNull(services);

        services.TryAddEnumerable(ServiceDescriptor.Singleton<IKafkaTransportManifestModule, TModule>());
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IKafkaRecoveryManifestModule, TModule>());
        return services;
    }

    public static IServiceCollection AddKafkaManifests(this IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);

        services.TryAddSingleton<IKafkaTransportManifest, KafkaTransportManifest>();
        services.TryAddSingleton<IKafkaRecoveryManifest, KafkaRecoveryManifest>();
        return services;
    }
}
