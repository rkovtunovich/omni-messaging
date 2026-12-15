using System.Collections.Concurrent;
using Infrastructure.Messaging.Abstraction;

namespace Infrastructure.Messaging.Testing;

public sealed class DeterministicTestTransport(
    DeterministicTestTransportBindingModule bindingModule,
    DeterministicTestTransportOptions options) : ITransportAdapter
{
    private readonly ConcurrentQueue<DeterministicTestDelivery> pending = new();
    private readonly ConcurrentQueue<DeterministicTestDelivery> completed = new();
    private readonly ConcurrentQueue<DeterministicTestDelivery> deadLetters = new();
    private readonly ConcurrentQueue<DeterministicTestDelivery> halted = new();
    private long deliverySequence;

    public string Name => DeterministicTestTransportBindingModule.TransportName;

    public IReadOnlyCollection<DeterministicTestDelivery> Pending => [.. pending];

    public IReadOnlyCollection<DeterministicTestDelivery> Completed => [.. completed];

    public IReadOnlyCollection<DeterministicTestDelivery> DeadLetters => [.. deadLetters];

    public IReadOnlyCollection<DeterministicTestDelivery> Halted => [.. halted];

    public TransportCapabilities GetCapabilities(TransportBindingSnapshot binding)
    {
        EnsureBinding(binding);

        return bindingModule.Capabilities;
    }

    public Task PublishAsync(OutboundTransportMessage message, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(message);
        ct.ThrowIfCancellationRequested();
        EnsureBinding(message.Binding);

        var failure = options.PublishFailureFactory?.Invoke(message);
        if (failure is not null)
            return Task.FromException(failure);

        if (message.Payload.Length > bindingModule.Capabilities.MaximumMessageSizeBytes)
            throw new MessageTooLargeEventPublishingException(
                DeterministicTestTransportBindingModule.TransportName,
                message.Payload.Length,
                bindingModule.Capabilities.MaximumMessageSizeBytes);

        var stableDeliveryKey = Interlocked.Increment(ref deliverySequence).ToString(
            System.Globalization.CultureInfo.InvariantCulture);
        pending.Enqueue(new DeterministicTestDelivery(message, stableDeliveryKey, 1));

        return Task.CompletedTask;
    }

    public async Task<MessageDispositionResult?> ProcessNextAsync(
        string subscriptionKey,
        IInboundMessageProcessor processor,
        CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(subscriptionKey);
        ArgumentNullException.ThrowIfNull(processor);
        ct.ThrowIfCancellationRequested();

        if (!pending.TryDequeue(out var delivery))
            return null;

        var message = delivery.Message;
        var identity = TransportDeliveryIdentity.Create(
            Name,
            subscriptionKey,
            message.Binding.Destination,
            delivery.StableDeliveryKey);
        var inbound = InboundTransportMessage.Create(
            message.Binding.LogicalRoute,
            subscriptionKey,
            message.Binding.Destination,
            identity,
            message.Headers,
            message.Payload);
        var result = await processor.ProcessAsync(inbound, ct);

        switch (result.Disposition)
        {
            case MessageDisposition.Complete:
                completed.Enqueue(delivery);
                break;
            case MessageDisposition.Retry:
                pending.Enqueue(delivery with { DeliveryAttempt = delivery.DeliveryAttempt + 1 });
                break;
            case MessageDisposition.DeadLetter:
                try
                {
                    await processor.ConfirmDeadLetterAsync(inbound, result, ct);
                    deadLetters.Enqueue(delivery);
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    pending.Enqueue(delivery);
                    throw;
                }
                catch (Exception exception)
                {
                    halted.Enqueue(delivery);
                    result = MessageDispositionResult.Halt(
                        "dead-letter-confirmation-failed",
                        exception,
                        "dead-letter-persistence");
                }
                break;
            case MessageDisposition.Halt:
                halted.Enqueue(delivery);
                break;
            default:
                throw new ArgumentOutOfRangeException(
                    nameof(result),
                    result.Disposition,
                    "Unsupported inbound message disposition.");
        }

        return result;
    }

    public void Duplicate(Guid eventId)
    {
        var delivery = pending.Concat(completed)
            .LastOrDefault(candidate => candidate.Message.EventId == eventId)
            ?? throw new KeyNotFoundException($"Event '{eventId}' was not published by the deterministic transport.");

        pending.Enqueue(delivery with { DeliveryAttempt = delivery.DeliveryAttempt + 1 });
    }

    private void EnsureBinding(TransportBindingSnapshot binding)
    {
        ArgumentNullException.ThrowIfNull(binding);

        if (!string.Equals(binding.TransportName, Name, StringComparison.OrdinalIgnoreCase)
            || !bindingModule.Bindings.Any(candidate => candidate.Snapshot() == binding))
        {
            throw new InvalidOperationException(
                $"Binding '{binding.TransportName}/{binding.BindingVersion}/{binding.Destination}' is not registered by the deterministic test transport.");
        }
    }
}
