using Infrastructure.Messaging.Abstraction;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;

namespace Infrastructure.Messaging.Outbox;

/// <summary>
/// Service collection extensions for configuring outbox persistence and dispatch services.
/// </summary>
public static class OutboxServiceCollectionExtensions
{
    /// <summary>
    /// Registers outbox services and options for the supplied DbContext.
    /// </summary>
    /// <param name="services">The service collection to configure.</param>
    /// <param name="configuration">The configuration root used to bind outbox options.</param>
    /// <returns>The updated service collection.</returns>
    public static IServiceCollection AddOutbox<TDbContext>(this IServiceCollection services, IConfiguration configuration)
        where TDbContext : DbContext, IOutboxDbContext
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configuration);

        var outboxSection = configuration.GetSection("Outbox");
        services.Configure<OutboxOptions>(outboxSection);

        var options = outboxSection.Get<OutboxOptions>() ?? new OutboxOptions();
        if (!options.Enabled)
        {
            services.TryAddSingleton<IEventOutbox, NullEventOutbox>();

            return services;
        }

        services.AddMessagingRuntime();
        services.AddOptions<OutboxOptions>().ValidateOnStart();
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IValidateOptions<OutboxOptions>, OutboxCleanupOptionsValidator>());
        services.TryAddSingleton(TimeProvider.System);
        services.TryAddSingleton<IOutboxPublishFailureClassifier, DefaultOutboxPublishFailureClassifier>();
        services.TryAddScoped<OutboxOrderingSaveChangesInterceptor>();
        services.TryAddScoped<IEventOutbox, EfCoreEventOutbox<TDbContext>>();
        services.TryAddScoped<EfCoreOutboxBindingRetirementGate<TDbContext>>();
        services.TryAddScoped<IOutboxBindingRetirementGate>(provider =>
            provider.GetRequiredService<EfCoreOutboxBindingRetirementGate<TDbContext>>());
        services.TryAddEnumerable(ServiceDescriptor.Singleton<Microsoft.Extensions.Hosting.IHostedService,
            OutboxBindingAvailabilityValidationHostedService<TDbContext>>());
        services.ConfigureDbContext<TDbContext>((provider, builder) =>
            builder.AddInterceptors(provider.GetRequiredService<OutboxOrderingSaveChangesInterceptor>()));

        if (options.DispatchEnabled)
            services.TryAddEnumerable(ServiceDescriptor.Singleton<Microsoft.Extensions.Hosting.IHostedService, OutboxDispatcher<TDbContext>>());

        if (options.CleanupEnabled)
            services.TryAddEnumerable(ServiceDescriptor.Singleton<Microsoft.Extensions.Hosting.IHostedService, OutboxCleanupService<TDbContext>>());

        return services;
    }
}
