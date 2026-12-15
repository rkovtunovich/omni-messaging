namespace Infrastructure.Messaging.Testing;

public sealed class DeterministicTestTransportBindingModule : ITransportBindingModule, IEventRouteUsageSource
{
    public const string TransportName = "deterministic-test";

    public DeterministicTestTransportBindingModule(DeterministicTestTransportOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        if (options.MaximumMessageSizeBytes <= 0)
            throw new ArgumentOutOfRangeException(nameof(options), "Maximum message size must be positive.");

        Capabilities = new TransportCapabilities(
            TransportCapability.AtLeastOnceDelivery
            | TransportCapability.CompetingConsumers
            | TransportCapability.FanOut
            | TransportCapability.PerKeyOrdering
            | TransportCapability.DeadLetter
            | TransportCapability.DelayedRedelivery
            | TransportCapability.RestartStableDeliveryIdentity
            | TransportCapability.Retention,
            options.MaximumMessageSizeBytes,
            ReplayWindow: TimeSpan.FromDays(1),
            Retention: TimeSpan.FromDays(1));
        Bindings = options.Routes
            .Select(route => new TransportBindingDescriptor(
                route.LogicalRoute,
                TransportName,
                route.BindingVersion,
                route.Destination,
                Capabilities))
            .ToArray();
        Routes = Array.AsReadOnly(
        [
            .. Bindings
                .Where(binding => binding.IsActive)
                .Select(binding => binding.LogicalRoute)
                .Distinct(StringComparer.OrdinalIgnoreCase)
        ]);
    }

    public string Name => TransportName;

    public TransportCapabilities Capabilities { get; }

    public IReadOnlyCollection<TransportBindingDescriptor> Bindings { get; }

    public IReadOnlyCollection<string> Routes { get; }
}
