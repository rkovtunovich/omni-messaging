using Infrastructure.Messaging.Abstraction;
using Infrastructure.Messaging.Runtime.Envelopes;
using Infrastructure.Messaging.Runtime.Transport;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Logging;

namespace Infrastructure.Messaging.Serialization;

public static class EventSerializationServiceCollectionExtensions
{
    /// <summary>
    /// Registers the transport-neutral contract, envelope, codec, and typed message factory pipeline.
    /// The caller supplies event catalogs, an envelope profile, and one or more transport bindings.
    /// </summary>
    public static IServiceCollection AddEventSerialization(
        this IServiceCollection services,
        IConfiguration configuration)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configuration);

        services.AddMessagingRuntime();
        services.AddRouteRuntimePolicy(configuration);
        services.TryAddSingleton<IEventPayloadMetadataProbe, JsonEventPayloadMetadataProbe>();
        services.TryAddSingleton<ISchemaRegistryIndex, SchemaRegistryIndex>();
        services.TryAddSingleton<IEventMetadataReader, EventMetadataReader>();
        services.TryAddSingleton<IEventCodecRegistry, EventCodecRegistry>();
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IEventCodec, AvroEventCodec>());
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IEventCodec, JsonEventCodec>());
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IEventCodec, MessagePackEventCodec>());
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IEventCodec, ProtobufEventCodec>());
        services.TryAddSingleton<ISensitivePayloadStore, NullSensitivePayloadStore>();
        services.TryAddSingleton<IDurableDeadLetterArchive, UnavailableDurableDeadLetterArchive>();
        services.Replace(ServiceDescriptor.Singleton<IOrderingKeyResolver, RuleBasedOrderingKeyResolver>());
        services.TryAddSingleton<IEventDeserializer>(provider => new SchemaRegistryEventDeserializer(
            provider.GetRequiredService<IEventMetadataReader>(),
            provider.GetRequiredService<IEventCodecRegistry>(),
            provider.GetRequiredService<EventEnvelopeProfile>(),
            validators: null,
            metrics: null,
            provider.GetRequiredService<ILogger<SchemaRegistryEventDeserializer>>()));
        services.TryAddSingleton<EventMessageFactory>();
        services.TryAddSingleton<IEventMessageFactory>(provider =>
            provider.GetRequiredService<EventMessageFactory>());
        services.TryAddSingleton<IInboundEventDecoder>(provider =>
            provider.GetRequiredService<EventMessageFactory>());

        return services;
    }
}
