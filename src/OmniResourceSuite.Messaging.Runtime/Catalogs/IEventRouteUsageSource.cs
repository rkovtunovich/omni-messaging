namespace Infrastructure.Messaging.Runtime.Catalogs;

/// <summary>
/// Supplies the logical routes used by one configured messaging adapter in the current host.
/// </summary>
public interface IEventRouteUsageSource
{
    IReadOnlyCollection<string> Routes { get; }
}
