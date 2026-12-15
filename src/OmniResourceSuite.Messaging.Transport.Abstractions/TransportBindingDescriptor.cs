namespace Infrastructure.Messaging.Transport.Abstractions;

public sealed record TransportBindingDescriptor(
    string LogicalRoute,
    string TransportName,
    string BindingVersion,
    string Destination,
    TransportCapabilities Capabilities,
    bool IsActive = true)
{
    public TransportBindingSnapshot Snapshot() => new(
        LogicalRoute,
        TransportName,
        BindingVersion,
        Destination);
}
