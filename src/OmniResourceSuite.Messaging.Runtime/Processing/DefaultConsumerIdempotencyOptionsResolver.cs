using Microsoft.Extensions.Options;

namespace Infrastructure.Messaging.Runtime.Processing;

public sealed class DefaultConsumerIdempotencyOptionsResolver(
    IOptions<IdempotencyOptions> options) : IConsumerIdempotencyOptionsResolver
{
    public IdempotencyOptions Resolve(string subscriptionKey)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(subscriptionKey);
        return options.Value;
    }
}
