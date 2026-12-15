using Microsoft.Extensions.DependencyInjection;

namespace Infrastructure.Messaging.Kafka;

internal sealed class EventConsumerFactory(
    ConsumerSettings consumerSettings,
    IServiceProvider serviceProvider) : IEventConsumerFactory
{
    public string Name => consumerSettings.Name;

    public IEventConsumer CreateConsumer() => CreateConsumer(consumerSettings, serviceProvider);

    internal static IEventConsumer CreateConsumer(
        ConsumerSettings consumerSettings,
        IServiceProvider serviceProvider)
    {
        return new EventConsumer(
            consumerSettings,
            serviceProvider.GetRequiredService<IOptions<KafkaSettings>>(),
            serviceProvider.GetRequiredService<IInboundEventDecoder>(),
            serviceProvider.GetRequiredService<IEventDispatcher>(),
            serviceProvider.GetRequiredService<IInboundMessageProcessor>(),
            serviceProvider.GetRequiredService<ILogger<EventConsumer>>(),
            serviceProvider.GetRequiredService<IConsumerFailureClassifier>(),
            serviceProvider.GetRequiredService<IConsumerFailurePolicy>(),
            serviceProvider.GetRequiredService<IDeadLetterQueueProducer>(),
            serviceProvider.GetRequiredService<ISensitivePayloadStore>(),
            serviceProvider.GetRequiredService<IServiceScopeFactory>(),
            serviceProvider.GetRequiredService<IIdempotencyKeyResolver>(),
            consumerSettings.ResolveIdempotencyOptions(serviceProvider.GetRequiredService<IOptions<IdempotencyOptions>>().Value),
            serviceProvider.GetRequiredService<IGuidGenerator>(),
            serviceProvider.GetRequiredService<TimeProvider>(),
            serviceProvider.GetRequiredService<IEventRouteCatalog>(),
            serviceProvider.GetRequiredService<IKafkaTransportManifest>(),
            serviceProvider.GetRequiredService<IKafkaRecoveryManifest>(),
            serviceProvider.GetRequiredService<IEventPayloadMetadataProbe>(),
            serviceProvider.GetRequiredService<EventEnvelopeProfile>(),
            serviceProvider.GetRequiredService<KafkaClientConfigFactory>(),
            durableDeadLetterArchive: serviceProvider.GetRequiredService<IDurableDeadLetterArchive>());
    }
}
