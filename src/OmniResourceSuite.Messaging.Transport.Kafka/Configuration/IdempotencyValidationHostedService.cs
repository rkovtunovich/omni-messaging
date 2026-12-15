using Infrastructure.Messaging.Idempotency.Abstractions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Infrastructure.Messaging.Kafka.Configuration;

/// <summary>
/// Hosted service that validates idempotency configuration during startup.
/// </summary>
public sealed class IdempotencyValidationHostedService(
    IOptions<IdempotencyOptions> idempotencyOptions,
    IServiceScopeFactory scopeFactory,
    ILogger<IdempotencyValidationHostedService> logger) : IHostedService
{
    public Task StartAsync(CancellationToken cancellationToken)
    {
        var options = idempotencyOptions.Value;
        if (!options.Enabled)
        {
            logger.LogInformation("Kafka consumer idempotency is disabled.");
            return Task.CompletedTask;
        }

        using var scope = scopeFactory.CreateScope();
        var store = scope.ServiceProvider.GetRequiredService<IConsumerIdempotencyStore>();

        if (store is NullConsumerIdempotencyStore)
        {
            throw new InvalidOperationException(
                "Consumer idempotency is enabled but no store is registered. " +
                "Register AddConsumerIdempotency<TDbContext>() or disable OmniEvents:Idempotency:Enabled.");
        }

        return Task.CompletedTask;
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
