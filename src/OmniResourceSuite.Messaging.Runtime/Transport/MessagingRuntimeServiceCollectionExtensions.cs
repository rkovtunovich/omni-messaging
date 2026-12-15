using Infrastructure.Messaging.Runtime.Catalogs;
using Infrastructure.Messaging.Runtime.Envelopes;
using Infrastructure.Messaging.Runtime.Processing;
using Infrastructure.Messaging.Runtime.Publishing;
using Microsoft.Extensions.Logging;

namespace Infrastructure.Messaging.Runtime.Transport;

public static class MessagingRuntimeServiceCollectionExtensions
{
    /// <summary>
    /// Registers transport-neutral messaging runtime services. Direct publishing is not atomic with
    /// application database changes; use <see cref="IEventOutbox"/> when both must commit together.
    /// </summary>
    public static IServiceCollection AddMessagingRuntime(this IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);

        services.AddEventContractCatalogs();
        services.TryAddSingleton<TimeProvider>(TimeProvider.System);
        services.TryAddSingleton<ITransportBindingCatalog, TransportBindingCatalogSet>();
        services.TryAddSingleton<ITransportAdapterRegistry, TransportAdapterRegistry>();
        services.TryAddSingleton<TransportAdapterCapabilityValidator>();
        services.TryAddEnumerable(
            ServiceDescriptor.Singleton<IHostedService, TransportCompositionValidationHostedService>());
        services.TryAddSingleton<IOrderingKeyResolver, NullOrderingKeyResolver>();
        services.TryAddSingleton<IConsumerIdempotencyStore, NullConsumerIdempotencyStore>();
        services.TryAddSingleton<IConsumerRetryAttemptStore, UnavailableConsumerRetryAttemptStore>();
        services.TryAddSingleton<IIdempotencyKeyResolver, NullIdempotencyKeyResolver>();
        services.TryAddSingleton<IConsumerIdempotencyOptionsResolver, DefaultConsumerIdempotencyOptionsResolver>();
        services.TryAddSingleton<IEventDispatchOptionsResolver, DefaultEventDispatchOptionsResolver>();
        services.TryAddSingleton<IInboundFailureClassifier, DefaultInboundFailureClassifier>();
        services.TryAddSingleton<IInboundProcessingPolicyResolver, DefaultInboundProcessingPolicyResolver>();
        services.AddOptions<IdempotencyOptions>();

        return services;
    }

    /// <summary>
    /// Registers transport-neutral inbound processing for a consumer composition.
    /// The composition must also provide an event dispatcher and inbound event decoder.
    /// </summary>
    public static IServiceCollection AddInboundMessageProcessing(this IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);

        services.AddMessagingRuntime();
        services.TryAddSingleton<IInboundMessageProcessor>(provider => new InboundMessageProcessor(
            provider.GetRequiredService<IInboundEventDecoder>(),
            provider.GetRequiredService<IEventDispatcher>(),
            provider.GetRequiredService<IEventDispatchOptionsResolver>(),
            provider.GetRequiredService<IIdempotencyKeyResolver>(),
            provider.GetRequiredService<IServiceScopeFactory>(),
            provider.GetRequiredService<IInboundFailureClassifier>(),
            provider.GetRequiredService<IInboundProcessingPolicyResolver>(),
            provider.GetRequiredService<IConsumerIdempotencyOptionsResolver>(),
            provider.GetRequiredService<EventEnvelopeProfile>(),
            provider.GetRequiredService<IGuidGenerator>(),
            provider.GetRequiredService<TimeProvider>(),
            provider.GetRequiredService<ILogger<InboundMessageProcessor>>()));

        return services;
    }

    /// <summary>
    /// Selects a registered transport adapter for direct and outbox publishing.
    /// </summary>
    public static IServiceCollection AddTransportPublishing(
        this IServiceCollection services,
        string transportName)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrWhiteSpace(transportName);

        var normalizedTransportName = transportName.Trim();
        var alreadySelected = services.Any(descriptor =>
            descriptor.ServiceType == typeof(TransportPublishingSelection)
            && descriptor.ImplementationInstance is TransportPublishingSelection selection
            && string.Equals(
                selection.TransportName,
                normalizedTransportName,
                StringComparison.OrdinalIgnoreCase));

        if (!alreadySelected)
            services.AddSingleton(new TransportPublishingSelection(normalizedTransportName));

        services.TryAddSingleton<IEventPublisher, TypedEventPublisher>();

        return services;
    }

    /// <summary>
    /// Removes an outbound transport selection while preserving selections for other adapters.
    /// </summary>
    public static IServiceCollection RemoveTransportPublishing(
        this IServiceCollection services,
        string transportName)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrWhiteSpace(transportName);

        var selections = services
            .Where(descriptor =>
                descriptor.ServiceType == typeof(TransportPublishingSelection)
                && descriptor.ImplementationInstance is TransportPublishingSelection selection
                && string.Equals(
                    selection.TransportName,
                    transportName,
                    StringComparison.OrdinalIgnoreCase))
            .ToArray();

        foreach (var selection in selections)
            services.Remove(selection);

        return services;
    }
}
