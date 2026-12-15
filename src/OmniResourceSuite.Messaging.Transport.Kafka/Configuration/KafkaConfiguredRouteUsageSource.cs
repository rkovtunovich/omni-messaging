namespace Infrastructure.Messaging.Kafka.Configuration;

internal sealed class KafkaConfiguredRouteUsageSource : IEventRouteUsageSource
{
    public KafkaConfiguredRouteUsageSource(
        IOptions<KafkaSettings> settings,
        IEventRouteCatalog routeCatalog)
    {
        ArgumentNullException.ThrowIfNull(settings);
        ArgumentNullException.ThrowIfNull(routeCatalog);

        var routes = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

        foreach (var producer in settings.Value.Producers)
            AddMappedRoute(routes, producer.SchemaId, routeCatalog);

        foreach (var consumer in settings.Value.Consumers)
            foreach (var contractId in consumer.SchemaIds ?? [])
                AddMappedRoute(routes, contractId, routeCatalog);

        Routes = Array.AsReadOnly([.. routes.Order(StringComparer.Ordinal)]);
    }

    public IReadOnlyCollection<string> Routes { get; }

    private static void AddMappedRoute(
        ISet<string> routes,
        string? contractId,
        IEventRouteCatalog routeCatalog)
    {
        if (string.IsNullOrWhiteSpace(contractId))
            return;

        if (routeCatalog.TryGetRouteForSchema(contractId, out var route))
            routes.Add(route);
    }
}
