using Infrastructure.Messaging.Idempotency.Abstractions;
using Infrastructure.Messaging.Kafka.Configuration.Settings;
using Microsoft.Extensions.Hosting;

namespace Infrastructure.Messaging.Kafka.Configuration;

/// <summary>
/// Hosted service that validates Kafka topology during startup.
/// </summary>
public sealed class KafkaTopologyValidationHostedService(
    IKafkaTopologyValidator validator,
    IOptions<KafkaSettings> kafkaOptions,
    IOptions<IdempotencyOptions> idempotencyOptions,
    ILogger<KafkaTopologyValidationHostedService> logger) : IHostedService
{
    public Task StartAsync(CancellationToken cancellationToken)
    {
        var settings = kafkaOptions.Value;
        var strictTopology = settings.StrictTopology
            ?? throw new InvalidOperationException("StrictTopology must be initialized by configuration.");

        if (!settings.ValidateTopology)
        {
            logger.LogInformation("Kafka topology validation is disabled.");
            return Task.CompletedTask;
        }

        validator.Validate(settings, idempotencyOptions.Value, strictTopology);
        return Task.CompletedTask;
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
