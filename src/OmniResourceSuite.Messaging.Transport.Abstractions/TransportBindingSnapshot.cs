namespace Infrastructure.Messaging.Transport.Abstractions;

public sealed record TransportBindingSnapshot(
    string LogicalRoute,
    string TransportName,
    string BindingVersion,
    string Destination)
{
    public static TransportBindingSnapshot Create(
        string logicalRoute,
        string transportName,
        string bindingVersion,
        string destination)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(logicalRoute);
        ArgumentException.ThrowIfNullOrWhiteSpace(transportName);
        ArgumentException.ThrowIfNullOrWhiteSpace(bindingVersion);
        ArgumentException.ThrowIfNullOrWhiteSpace(destination);

        return new TransportBindingSnapshot(
            logicalRoute.Trim(),
            transportName.Trim(),
            bindingVersion.Trim(),
            destination.Trim());
    }
}
