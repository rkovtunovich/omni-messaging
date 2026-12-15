namespace Infrastructure.Messaging.Idempotency;

internal static class ConsumerRetryAttemptStorage
{
    internal const string Scope = "__transport_delivery_retry_attempt";
}
