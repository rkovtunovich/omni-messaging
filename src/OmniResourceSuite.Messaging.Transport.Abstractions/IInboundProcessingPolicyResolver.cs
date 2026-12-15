namespace Infrastructure.Messaging.Transport.Abstractions;

public interface IInboundProcessingPolicyResolver
{
    InboundProcessingPolicy Resolve(string subscriptionKey);
}
