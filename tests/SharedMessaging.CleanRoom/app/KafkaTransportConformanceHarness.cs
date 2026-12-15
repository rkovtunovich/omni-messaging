using System.Text;
using Confluent.Kafka;
using Infrastructure.Messaging.Abstraction;
using Infrastructure.Messaging.Idempotency.Abstractions;
using Infrastructure.Messaging.Kafka;
using Infrastructure.Messaging.Kafka.Configuration;
using Infrastructure.Messaging.Kafka.Configuration.Settings;
using Infrastructure.Messaging.Serialization;
using Infrastructure.Messaging.Testing;
using Infrastructure.Messaging.Transport.Abstractions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using NSubstitute;

internal sealed class KafkaTransportConformanceHarness : ITransportAdapterConformanceHarness
{
    private readonly List<ServiceProvider> ownedProviders = [];
    private readonly SyntheticKafkaManifests manifests = new();

    public string TransportName => KafkaTransportBindingModule.TransportName;

    public TransportCapabilities Capabilities => KafkaTransportBindingModule.Capabilities;

    public async Task<string?> PublishAndReadOrderingKeyAsync(
        string orderingKey,
        CancellationToken ct = default)
    {
        var producer = Substitute.For<IProducer<string, byte[]>>();
        string? observed = null;
        producer.ProduceAsync(
                Arg.Any<string>(),
                Arg.Any<Message<string, byte[]>>(),
                Arg.Any<CancellationToken>())
            .Returns(callInfo =>
            {
                var cancellationToken = callInfo.ArgAt<CancellationToken>(2);
                if (cancellationToken.IsCancellationRequested)
                    return Task.FromCanceled<DeliveryResult<string, byte[]>>(cancellationToken);

                observed = callInfo.ArgAt<Message<string, byte[]>>(1).Key;
                return Task.FromResult(new DeliveryResult<string, byte[]>
                {
                    Status = PersistenceStatus.Persisted,
                    Topic = callInfo.ArgAt<string>(0)
                });
            });

        using var publisher = CreatePublisher(producer);
        await publisher.PublishAsync(CreateOutbound(orderingKey: orderingKey), ct);
        return observed;
    }

    public async Task PublishOversizedAsync(CancellationToken ct = default)
    {
        var producer = Substitute.For<IProducer<string, byte[]>>();
        using var publisher = CreatePublisher(producer);
        var oversized = checked((int)KafkaTransportBindingModule.Capabilities.MaximumMessageSizeBytes + 1);
        await publisher.PublishAsync(CreateOutbound(payload: new byte[oversized]), ct);
    }

    public async Task<TransportDispositionObservation> ProcessDispositionAsync(
        MessageDisposition disposition,
        CancellationToken ct = default)
    {
        var processor = Substitute.For<IInboundMessageProcessor>();
        processor.ProcessAsync(Arg.Any<InboundTransportMessage>(), Arg.Any<CancellationToken>())
            .Returns(CreateDisposition(disposition));
        var consumer = CreateConsumer(processor, out var kafka, out var deadLetterProducer);
        var delivery = CreateDelivery();
        kafka.Consume(Arg.Any<CancellationToken>())
            .Returns(
                _ => delivery,
                callInfo => throw new OperationCanceledException(callInfo.ArgAt<CancellationToken>(0)));
        var halted = false;

        try
        {
            await consumer.StartConsumingAsync(ct);
        }
        catch (InvalidOperationException) when (disposition is MessageDisposition.Halt)
        {
            halted = true;
        }

        var completed = kafka.ReceivedCalls().Any(call =>
            call.GetMethodInfo().Name == nameof(IConsumer<Ignore, byte[]>.Commit));
        var retried = kafka.ReceivedCalls().Any(call =>
            call.GetMethodInfo().Name == nameof(IConsumer<Ignore, byte[]>.Seek));
        var deadLettered = deadLetterProducer.ReceivedCalls().Any();
        return new TransportDispositionObservation(completed, retried, deadLettered, halted);
    }

    public async Task<IReadOnlyList<TransportDeliveryIdentity>> ObserveDuplicateDeliveryIdentitiesAsync(
        CancellationToken ct = default)
    {
        var identities = new List<TransportDeliveryIdentity>();
        var processor = Substitute.For<IInboundMessageProcessor>();
        processor.ProcessAsync(
                Arg.Do<InboundTransportMessage>(message => identities.Add(message.DeliveryIdentity)),
                Arg.Any<CancellationToken>())
            .Returns(MessageDispositionResult.Complete());
        var consumer = CreateConsumer(processor, out var kafka, out _);
        var delivery = CreateDelivery();
        kafka.Consume(Arg.Any<CancellationToken>())
            .Returns(
                _ => delivery,
                _ => delivery,
                callInfo => throw new OperationCanceledException(callInfo.ArgAt<CancellationToken>(0)));

        await consumer.StartConsumingAsync(ct);
        return identities;
    }

    public async Task<bool> StopReceivingAsync(CancellationToken ct = default)
    {
        ct.ThrowIfCancellationRequested();
        using var cancellation = new CancellationTokenSource();
        var processor = Substitute.For<IInboundMessageProcessor>();
        var consumer = CreateConsumer(processor, out var kafka, out _);
        kafka.Consume(Arg.Any<CancellationToken>())
            .Returns(_ =>
            {
                cancellation.Cancel();
                throw new OperationCanceledException(cancellation.Token);
            });

        await consumer.StartConsumingAsync(cancellation.Token);
        return kafka.ReceivedCalls().Any(call =>
            call.GetMethodInfo().Name == nameof(IConsumer<Ignore, byte[]>.Close));
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var provider in ownedProviders)
            await provider.DisposeAsync();
    }

    private EventPublisher CreatePublisher(IProducer<string, byte[]> producer) =>
        new(
            Options.Create(CreateKafkaSettings()),
            NullLogger<EventPublisher>.Instance,
            CreateConfigFactory(),
            CleanRoomContractSupport.Catalogs,
            manifests,
            _ => producer);

    private EventConsumer CreateConsumer(
        IInboundMessageProcessor processor,
        out IConsumer<Ignore, byte[]> kafka,
        out IDeadLetterQueueProducer deadLetterProducer)
    {
        var settings = CreateKafkaSettings();
        var consumerSettings = new ConsumerSettings
        {
            Name = CleanRoomContractSupport.Subscription,
            GroupId = "clean-room-group",
            SchemaIds = [CleanRoomContractSupport.ContractId],
            MaxProcessingAttempts = 3,
            DeadLetterTopicName = CleanRoomContractSupport.DeadLetterDestination
        };
        var decoder = Substitute.For<IInboundEventDecoder>();
        var dispatcher = Substitute.For<IEventDispatcher>();
        var failureClassifier = Substitute.For<IConsumerFailureClassifier>();
        failureClassifier.Classify(Arg.Any<Exception>())
            .Returns(new ConsumerFailure(ConsumerFailureCategory.Handler, false));
        var failurePolicy = Substitute.For<IConsumerFailurePolicy>();
        failurePolicy.DecideAsync(Arg.Any<ConsumerFailureContext>(), Arg.Any<CancellationToken>())
            .Returns(ConsumerFailureAction.DeadLetter);
        deadLetterProducer = Substitute.For<IDeadLetterQueueProducer>();
        deadLetterProducer.ProduceAsync(Arg.Any<DeadLetterRecord>(), Arg.Any<CancellationToken>())
            .Returns(Task.CompletedTask);
        var sensitivePayloadStore = Substitute.For<ISensitivePayloadStore>();
        var idempotencyKeyResolver = Substitute.For<IIdempotencyKeyResolver>();
        var scopeFactory = CreateScopeFactory();
        var guidGenerator = new CleanRoomGuidGenerator();
        kafka = Substitute.For<IConsumer<Ignore, byte[]>>();
        var capturedKafka = kafka;

        return new EventConsumer(
            consumerSettings,
            Options.Create(settings),
            decoder,
            dispatcher,
            processor,
            NullLogger<EventConsumer>.Instance,
            failureClassifier,
            failurePolicy,
            deadLetterProducer,
            sensitivePayloadStore,
            scopeFactory,
            idempotencyKeyResolver,
            new IdempotencyOptions { Enabled = true },
            guidGenerator,
            TimeProvider.System,
            CleanRoomContractSupport.Catalogs,
            manifests,
            manifests,
            new JsonEventPayloadMetadataProbe(),
            CleanRoomContractSupport.EnvelopeProfile,
            CreateConfigFactory(),
            _ => capturedKafka,
            _ => TimeSpan.Zero);
    }

    private IServiceScopeFactory CreateScopeFactory()
    {
        var idempotencyStore = Substitute.For<IConsumerIdempotencyStore>();
        var retryStore = Substitute.For<IConsumerRetryAttemptStore>();
        retryStore.ClearAsync(Arg.Any<ConsumerRetryAttemptKey>(), Arg.Any<CancellationToken>())
            .Returns(false);
        var provider = new ServiceCollection()
            .AddSingleton(idempotencyStore)
            .AddSingleton(retryStore)
            .BuildServiceProvider();
        ownedProviders.Add(provider);
        return provider.GetRequiredService<IServiceScopeFactory>();
    }

    private static KafkaClientConfigFactory CreateConfigFactory() =>
        new(
            NullLogger<KafkaClientConfigFactory>.Instance);

    private static KafkaSettings CreateKafkaSettings() => new()
    {
        BootstrapServers = "clean-room.invalid:9093",
        StrictTopology = true,
        StrictEventId = true,
        Security = new KafkaSecuritySettings
        {
            UseTls = true,
            UseSasl = false,
            AllowPlaintext = false
        },
        ConsumerDefaults = new ConsumerDefaults
        {
            CommitBatchSize = 1,
            CommitIntervalMs = 0,
            MaxProcessingAttempts = 3
        }
    };

    private static OutboundTransportMessage CreateOutbound(
        string? orderingKey = "ordering-key",
        byte[]? payload = null) =>
        OutboundTransportMessage.Create(
            Guid.CreateVersion7(),
            CleanRoomContractSupport.ContractId,
            1,
            TransportBindingSnapshot.Create(
                CleanRoomContractSupport.LogicalRoute,
                KafkaTransportBindingModule.TransportName,
                KafkaTransportBindingModule.BindingVersion,
                CleanRoomContractSupport.Destination),
            "application/json",
            new Dictionary<string, string?>(),
            payload ?? "payload"u8.ToArray(),
            orderingKey);

    private static ConsumeResult<Ignore, byte[]> CreateDelivery() => new()
    {
        Topic = CleanRoomContractSupport.Destination,
        Partition = new Partition(0),
        Offset = new Offset(42),
        Message = new Message<Ignore, byte[]>
        {
            Value = "payload"u8.ToArray(),
            Headers =
            [
                new Header(
                    CleanRoomContractSupport.EnvelopeProfile.Headers.SchemaId,
                    Encoding.UTF8.GetBytes(CleanRoomContractSupport.ContractId)),
                new Header(
                    CleanRoomContractSupport.EnvelopeProfile.Headers.SchemaVersion,
                    "1"u8.ToArray()),
                new Header(
                    CleanRoomContractSupport.EnvelopeProfile.Headers.ContentType,
                    "application/json"u8.ToArray())
            ]
        }
    };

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
