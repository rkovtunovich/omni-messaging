namespace Infrastructure.Messaging.Testing;

public sealed class DeterministicTestTransportOptions
{
    public long MaximumMessageSizeBytes { get; set; } = 1_000_000;

    public Func<OutboundTransportMessage, Exception?>? PublishFailureFactory { get; set; }

    public IList<DeterministicTestTransportRoute> Routes { get; } = [];

    public void AddRoute(
        string logicalRoute,
        string destination,
        string bindingVersion = "1",
        RouteTransportRequirements? requirements = null)
    {
        Routes.Add(new DeterministicTestTransportRoute(
            logicalRoute,
            destination,
            bindingVersion,
            requirements));
    }
}

public sealed record DeterministicTestTransportRoute(
    string LogicalRoute,
    string Destination,
    string BindingVersion,
    RouteTransportRequirements? Requirements);
