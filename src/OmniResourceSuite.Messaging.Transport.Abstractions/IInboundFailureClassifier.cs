namespace Infrastructure.Messaging.Transport.Abstractions;

public interface IInboundFailureClassifier
{
    InboundFailureClassification Classify(Exception exception);
}
