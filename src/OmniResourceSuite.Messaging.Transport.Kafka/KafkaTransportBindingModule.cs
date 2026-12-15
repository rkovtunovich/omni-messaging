namespace Infrastructure.Messaging.Kafka;

public sealed class KafkaTransportBindingModule : ITransportBindingModule
{
    public const string TransportName = "kafka";
    public const string BindingVersion = "1";
    private const long DefaultMaximumMessageSizeBytes = 1_000_000;

    public static TransportCapabilities Capabilities { get; } = CreateCapabilities();

    public KafkaTransportBindingModule(
        IKafkaTransportManifest transportManifest,
        IEventRouteCatalog routeCatalog)
    {
        ArgumentNullException.ThrowIfNull(transportManifest);
        ArgumentNullException.ThrowIfNull(routeCatalog);

        Name = "omni.kafka.bindings";
        Bindings = BuildBindings(transportManifest, routeCatalog);
    }

    public string Name { get; }

    public IReadOnlyCollection<TransportBindingDescriptor> Bindings { get; }

    private static IReadOnlyCollection<TransportBindingDescriptor> BuildBindings(
        IKafkaTransportManifest transportManifest,
        IEventRouteCatalog routeCatalog)
    {
        var destinationsByRoute = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);

        foreach (var (contractId, destination) in transportManifest.SchemaDestinations)
        {
            if (!routeCatalog.TryGetRouteForSchema(contractId, out var route))
                throw new InvalidOperationException($"Kafka binding references unknown contract '{contractId}'.");

            if (destinationsByRoute.TryGetValue(route, out var existingDestination)
                && !string.Equals(existingDestination, destination, StringComparison.Ordinal))
                throw new InvalidOperationException(
                    $"Logical route '{route}' maps to conflicting Kafka destinations '{existingDestination}' and '{destination}'.");

            destinationsByRoute[route] = destination;
        }

        return
        [
            .. destinationsByRoute
                .OrderBy(binding => binding.Key, StringComparer.Ordinal)
                .Select(binding => new TransportBindingDescriptor(
                    binding.Key,
                    TransportName,
                    BindingVersion,
                    binding.Value,
                    Capabilities))
        ];
    }

    private static TransportCapabilities CreateCapabilities() => new(
        TransportCapability.AtLeastOnceDelivery
        | TransportCapability.CompetingConsumers
        | TransportCapability.FanOut
        | TransportCapability.PerKeyOrdering
        | TransportCapability.DeadLetter
        | TransportCapability.DelayedRedelivery
        | TransportCapability.RestartStableDeliveryIdentity
        | TransportCapability.Retention
        | TransportCapability.Compaction,
        DefaultMaximumMessageSizeBytes);
}
