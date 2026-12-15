namespace Infrastructure.Messaging.Transport.Abstractions;

public interface IInboundMessageProcessor
{
    Task<MessageDispositionResult> ProcessAsync(
        InboundTransportMessage message,
        CancellationToken ct = default);

    Task ConfirmDeadLetterAsync(
        InboundTransportMessage message,
        MessageDispositionResult result,
        CancellationToken ct = default);
}
