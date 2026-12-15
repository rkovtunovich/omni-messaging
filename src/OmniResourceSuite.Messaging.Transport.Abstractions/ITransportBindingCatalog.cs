namespace Infrastructure.Messaging.Transport.Abstractions;

public interface ITransportBindingCatalog
{
    IReadOnlyCollection<TransportBindingDescriptor> All { get; }

    TransportBindingDescriptor GetForRoute(string logicalRoute);

    TransportBindingDescriptor Get(TransportBindingSnapshot snapshot);

    bool TryGet(TransportBindingSnapshot snapshot, out TransportBindingDescriptor binding);
}
