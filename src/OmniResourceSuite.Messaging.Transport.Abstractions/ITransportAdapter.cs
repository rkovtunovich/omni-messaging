namespace Infrastructure.Messaging.Transport.Abstractions;

public interface ITransportAdapter
{
    string Name { get; }

    TransportCapabilities GetCapabilities(TransportBindingSnapshot binding);

    Task PublishAsync(OutboundTransportMessage message, CancellationToken ct = default);
}
