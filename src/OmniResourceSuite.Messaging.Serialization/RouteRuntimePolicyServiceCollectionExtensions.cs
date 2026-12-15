using Infrastructure.Messaging.Runtime.Catalogs;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;

namespace Infrastructure.Messaging.Serialization;

/// <summary>
/// Service collection extensions for configuring logical-route runtime policies.
/// </summary>
public static class RouteRuntimePolicyServiceCollectionExtensions
{
    /// <summary>
    /// Registers <see cref="IRouteRuntimePolicy"/> and its configuration sources.
    /// </summary>
    /// <param name="services">The service collection to configure.</param>
    /// <param name="configuration">The configuration root used to bind options.</param>
    /// <returns>The updated service collection.</returns>
    public static IServiceCollection AddRouteRuntimePolicy(this IServiceCollection services, IConfiguration configuration)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configuration);

        services.AddOptions<OmniEventsOptions>()
            .Bind(configuration.GetSection(OmniEventsOptions.SectionName))
            .ValidateOnStart();
        services.TryAddSingleton<IConfiguration>(configuration);
        services.TryAddEnumerable(
            ServiceDescriptor.Singleton<IValidateOptions<OmniEventsOptions>, OmniEventsOptionsValidator>());
        services.TryAddSingleton<IRouteRuntimePolicy, RouteRuntimePolicy>();

        return services;
    }
}
