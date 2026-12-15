namespace Infrastructure.Messaging.Runtime.Publishing;

public sealed class NullOrderingKeyResolver : IOrderingKeyResolver
{
    public string? TryResolve(EventOrderingContext context)
    {
        ArgumentNullException.ThrowIfNull(context);
        return null;
    }
}
