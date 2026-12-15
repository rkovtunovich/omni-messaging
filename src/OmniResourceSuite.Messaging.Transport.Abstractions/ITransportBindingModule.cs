namespace Infrastructure.Messaging.Transport.Abstractions;

public interface ITransportBindingModule
{
    string Name { get; }

    IReadOnlyCollection<TransportBindingDescriptor> Bindings { get; }
}
