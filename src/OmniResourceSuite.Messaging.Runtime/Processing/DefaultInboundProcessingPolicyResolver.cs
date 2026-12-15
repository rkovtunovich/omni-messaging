namespace Infrastructure.Messaging.Runtime.Processing;

public sealed class DefaultInboundProcessingPolicyResolver : IInboundProcessingPolicyResolver
{
    public InboundProcessingPolicy Resolve(string subscriptionKey)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(subscriptionKey);

        return InboundProcessingPolicy.Default;
    }
}
