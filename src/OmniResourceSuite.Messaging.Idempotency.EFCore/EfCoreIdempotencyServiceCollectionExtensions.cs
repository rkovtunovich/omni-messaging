using Infrastructure.Messaging.Idempotency.Abstractions;
using Infrastructure.Messaging.Runtime.Processing;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;

namespace Infrastructure.Messaging.Idempotency;

/// <summary>
/// Service collection extensions for EF Core consumer idempotency.
/// </summary>
public static class EfCoreIdempotencyServiceCollectionExtensions
{
    /// <summary>
    /// Registers EF Core consumer idempotency dependencies.
    /// </summary>
    /// <param name="services">The service collection.</param>
    /// <param name="configuration">The configuration root.</param>
    /// <typeparam name="TDbContext">The EF Core DbContext for idempotency storage.</typeparam>
    /// <returns>The updated service collection.</returns>
    public static IServiceCollection AddEfCoreConsumerIdempotency<TDbContext>(
        this IServiceCollection services,
        IConfiguration configuration)
        where TDbContext : DbContext, IConsumerIdempotencyDbContext
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configuration);

        var section = configuration.GetSection("OmniEvents:Idempotency");
        services.Configure<IdempotencyOptions>(section);

        services.RemoveAll<IConsumerIdempotencyStore>();
        services.AddScoped<IConsumerIdempotencyStore, EfCoreConsumerIdempotencyStore<TDbContext>>();

        services.RemoveAll<IConsumerRetryAttemptStore>();
        services.AddScoped<IConsumerRetryAttemptStore, EfCoreConsumerRetryAttemptStore<TDbContext>>();

        services.RemoveAll<IIdempotencyKeyResolver>();
        services.AddSingleton<IIdempotencyKeyResolver, DefaultIdempotencyKeyResolver>();
        services.TryAddSingleton<TimeProvider>(TimeProvider.System);

        return services;
    }

    /// <summary>
    /// Registers EF Core consumer idempotency with background cleanup.
    /// </summary>
    /// <param name="services">The service collection.</param>
    /// <param name="configuration">The configuration root.</param>
    /// <typeparam name="TDbContext">The EF Core DbContext for idempotency storage.</typeparam>
    /// <returns>The updated service collection.</returns>
    public static IServiceCollection AddConsumerIdempotency<TDbContext>(
        this IServiceCollection services,
        IConfiguration configuration)
        where TDbContext : DbContext, IConsumerIdempotencyDbContext
    {
        services.AddEfCoreConsumerIdempotency<TDbContext>(configuration);
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, ConsumerIdempotencyCleanupService<TDbContext>>());

        return services;
    }
}
