namespace Infrastructure.Messaging.Transport.Abstractions;

public interface ITransportAdapterRegistry
{
    ITransportAdapter Get(string transportName);

    bool TryGet(string transportName, out ITransportAdapter adapter);
}
