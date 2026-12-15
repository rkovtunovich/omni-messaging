using System.Collections.ObjectModel;

namespace Infrastructure.Messaging.Runtime.Transport;

public sealed class TransportAdapterRegistry : ITransportAdapterRegistry
{
    private readonly IReadOnlyDictionary<string, ITransportAdapter> adapters;

    public TransportAdapterRegistry(IEnumerable<ITransportAdapter> adapters)
    {
        ArgumentNullException.ThrowIfNull(adapters);

        var registered = new Dictionary<string, ITransportAdapter>(StringComparer.OrdinalIgnoreCase);
        foreach (var adapter in adapters)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(adapter.Name);
            if (!registered.TryAdd(adapter.Name, adapter))
                throw new InvalidOperationException($"Transport adapter '{adapter.Name}' is registered more than once.");
        }

        this.adapters = new ReadOnlyDictionary<string, ITransportAdapter>(registered);
    }

    public ITransportAdapter Get(string transportName) =>
        TryGet(transportName, out var adapter)
            ? adapter
            : throw new KeyNotFoundException($"Transport adapter '{transportName}' is not registered.");

    public bool TryGet(string transportName, out ITransportAdapter adapter)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(transportName);

        return adapters.TryGetValue(transportName, out adapter!);
    }
}
