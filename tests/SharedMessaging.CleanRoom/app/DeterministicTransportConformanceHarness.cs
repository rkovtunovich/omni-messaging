using Infrastructure.Messaging.Abstraction;
using Infrastructure.Messaging.Testing;
using Infrastructure.Messaging.Transport.Abstractions;
using NSubstitute;

internal sealed class DeterministicTransportConformanceHarness : ITransportAdapterConformanceHarness
{
    public string TransportName => DeterministicTestTransportBindingModule.TransportName;

    public TransportCapabilities Capabilities => CreateTransport().GetCapabilities(CreateMessage().Binding);

    public async Task<string?> PublishAndReadOrderingKeyAsync(
        string orderingKey,
        CancellationToken ct = default)
    {
        var transport = CreateTransport();
        await transport.PublishAsync(CreateMessage(orderingKey: orderingKey), ct);
        return transport.Pending.Single().Message.OrderingKey;
    }

    public Task PublishOversizedAsync(CancellationToken ct = default)
    {
        var transport = CreateTransport(maximumMessageSizeBytes: 4);
        return transport.PublishAsync(CreateMessage(payload: new byte[5]), ct);
    }

    public async Task<TransportDispositionObservation> ProcessDispositionAsync(
        MessageDisposition disposition,
        CancellationToken ct = default)
    {
        var transport = CreateTransport();
        await transport.PublishAsync(CreateMessage(), ct);
        var processor = Substitute.For<IInboundMessageProcessor>();
        processor.ProcessAsync(Arg.Any<InboundTransportMessage>(), Arg.Any<CancellationToken>())
            .Returns(CreateDisposition(disposition));

        var observed = await transport.ProcessNextAsync(CleanRoomContractSupport.Subscription, processor, ct);
        return new TransportDispositionObservation(
            transport.Completed.Count > 0 || transport.DeadLetters.Count > 0,
            transport.Pending.Count > 0,
            transport.DeadLetters.Count > 0,
            observed?.Disposition is MessageDisposition.Halt);
    }

    public async Task<IReadOnlyList<TransportDeliveryIdentity>> ObserveDuplicateDeliveryIdentitiesAsync(
        CancellationToken ct = default)
    {
        var transport = CreateTransport();
        var message = CreateMessage();
        var identities = new List<TransportDeliveryIdentity>();
        var processor = Substitute.For<IInboundMessageProcessor>();
        processor.ProcessAsync(
                Arg.Do<InboundTransportMessage>(inbound => identities.Add(inbound.DeliveryIdentity)),
                Arg.Any<CancellationToken>())
            .Returns(MessageDispositionResult.Complete());

        await transport.PublishAsync(message, ct);
        await transport.ProcessNextAsync(CleanRoomContractSupport.Subscription, processor, ct);
        transport.Duplicate(message.EventId);
        await transport.ProcessNextAsync(CleanRoomContractSupport.Subscription, processor, ct);
        return identities;
    }

    public async Task<bool> StopReceivingAsync(CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        using var cancellation = new CancellationTokenSource();
        cancellation.Cancel();
        var transport = CreateTransport();
        var processor = Substitute.For<IInboundMessageProcessor>();

        try
        {
            await transport.ProcessNextAsync(
                CleanRoomContractSupport.Subscription,
                processor,
                cancellation.Token);
        }
        catch (OperationCanceledException)
        {
            return true;
        }

        return false;
    }

    public ValueTask DisposeAsync() => ValueTask.CompletedTask;

    private static DeterministicTestTransport CreateTransport(
        long maximumMessageSizeBytes = 1_000_000)
    {
        var options = new DeterministicTestTransportOptions
        {
            MaximumMessageSizeBytes = maximumMessageSizeBytes
        };
        options.AddRoute(
            CleanRoomContractSupport.LogicalRoute,
            CleanRoomContractSupport.Destination);
        return new DeterministicTestTransport(
            new DeterministicTestTransportBindingModule(options),
            options);
    }

    private static OutboundTransportMessage CreateMessage(
        string? orderingKey = "ordering-key",
        byte[]? payload = null) =>
        OutboundTransportMessage.Create(
            Guid.CreateVersion7(),
            CleanRoomContractSupport.ContractId,
            1,
            TransportBindingSnapshot.Create(
                CleanRoomContractSupport.LogicalRoute,
                DeterministicTestTransportBindingModule.TransportName,
                "1",
                CleanRoomContractSupport.Destination),
            "application/json",
            new Dictionary<string, string?>(),
            payload ?? "payload"u8.ToArray(),
            orderingKey);

    private static MessageDispositionResult CreateDisposition(MessageDisposition disposition) =>
        disposition switch
        {
            MessageDisposition.Complete => MessageDispositionResult.Complete(),
            MessageDisposition.Retry => MessageDispositionResult.Retry("retry", TimeSpan.Zero),
            MessageDisposition.DeadLetter => MessageDispositionResult.DeadLetter(
                "invalid",
                failureCategory: "validation"),
            MessageDisposition.Halt => MessageDispositionResult.Halt(
                "halt",
                new InvalidOperationException("halt")),
            _ => throw new ArgumentOutOfRangeException(nameof(disposition), disposition, null)
        };
}
