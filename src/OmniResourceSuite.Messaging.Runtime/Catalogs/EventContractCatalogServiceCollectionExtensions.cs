using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Infrastructure.Messaging.Runtime.Catalogs;

/// <summary>
/// Registers explicit contract modules and their narrow catalog views.
/// </summary>
public static class EventContractCatalogServiceCollectionExtensions
{
    public static IServiceCollection AddEventContractCatalogModule<TModule>(this IServiceCollection services)
        where TModule : class, IEventContractCatalogModule
    {
        ArgumentNullException.ThrowIfNull(services);

        services.TryAddEnumerable(ServiceDescriptor.Singleton<IEventContractCatalogModule, TModule>());
        return services;
    }

    public static IServiceCollection AddEventContractCatalogs(this IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);

        services.TryAddSingleton<EventContractCatalogSet>();
        services.TryAddSingleton<IEventSchemaCatalog>(provider => provider.GetRequiredService<EventContractCatalogSet>());
        services.TryAddSingleton<IEventRouteCatalog>(provider => provider.GetRequiredService<EventContractCatalogSet>());
        services.TryAddSingleton<IEventSecurityPolicyCatalog>(provider => provider.GetRequiredService<EventContractCatalogSet>());
        services.TryAddSingleton<IEventConsumerPolicyCatalog>(provider => provider.GetRequiredService<EventContractCatalogSet>());
        services.TryAddSingleton<IEventCodecMetadataCatalog>(provider => provider.GetRequiredService<EventContractCatalogSet>());
        return services;
    }
}
