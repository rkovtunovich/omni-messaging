namespace Infrastructure.Messaging.Idempotency.Abstractions;

/// <summary>
/// Resolves the effective claim policy for one logical consumer subscription.
/// Adapters may overlay subscription settings on the host defaults. Resolve once
/// per delivery so header and decoded-payload claims use the same policy.
/// </summary>
public interface IConsumerIdempotencyOptionsResolver
{
    IdempotencyOptions Resolve(string subscriptionKey);
}
