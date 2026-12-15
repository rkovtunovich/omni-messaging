using Infrastructure.Messaging.Abstraction;

namespace Infrastructure.Messaging.Outbox;

/// <summary>
/// Default outbox publisher failure classifier.
/// </summary>
public sealed class DefaultOutboxPublishFailureClassifier : IOutboxPublishFailureClassifier
{
    public OutboxPublishFailure Classify(Exception exception)
    {
        ArgumentNullException.ThrowIfNull(exception);

        if (Contains<PermanentEventPublishingException>(exception))
            return OutboxPublishFailure.Permanent("permanent_publish_failure");

        if (Contains<TransientEventPublishingException>(exception))
            return OutboxPublishFailure.Transient("transient_publish_failure");

        if (Contains<TimeoutException>(exception))
            return OutboxPublishFailure.Transient("timeout");

        if (Contains<HttpRequestException>(exception))
            return OutboxPublishFailure.Transient("http_dependency");

        return OutboxPublishFailure.Permanent("unexpected_publish_failure");
    }

    private static bool Contains<TException>(Exception exception)
        where TException : Exception
    {
        for (var current = exception; current is not null; current = current.InnerException)
            if (current is TException)
                return true;

        return false;
    }
}
