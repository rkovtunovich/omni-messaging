namespace Infrastructure.Messaging.Runtime.Transport;

/// <summary>
/// Identifies a transport explicitly selected for outbound publishing by solution composition.
/// </summary>
public sealed record TransportPublishingSelection
{
    public TransportPublishingSelection(string transportName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(transportName);

        TransportName = transportName.Trim();
    }

    public string TransportName { get; }
}
