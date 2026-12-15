namespace Infrastructure.Messaging.Abstraction;

/// <summary>
/// Decodes a transport-neutral inbound message into its registered event contract.
/// </summary>
public interface IInboundEventDecoder
{
    IEvent Decode(InboundTransportMessage message);
}
