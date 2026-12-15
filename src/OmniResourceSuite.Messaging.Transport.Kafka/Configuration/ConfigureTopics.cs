using Infrastructure.Messaging.Kafka.Configuration.Settings;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Infrastructure.Messaging.Kafka.Configuration;

/// <summary>
/// Host extensions for ensuring Kafka topics exist during startup.
/// </summary>
public static class ConfigureTopics
{
    /// <summary>
    /// Ensures Kafka topics are created based on the generated catalog when enabled.
    /// </summary>
    /// <param name="host">The host providing required services.</param>
    /// <returns>A task that completes when topic creation has finished.</returns>
    public static async Task EnsureKafkaTopicsCreated(this IHost host)
    {
        var topicManager = host.Services.GetRequiredService<ITopicManager>();
        var appLifetime = host.Services.GetRequiredService<IHostApplicationLifetime>();
        var environment = host.Services.GetRequiredService<IHostEnvironment>();
        var kafkaSettings = host.Services.GetRequiredService<IOptions<KafkaSettings>>().Value;
        var logger = host.Services.GetRequiredService<ILoggerFactory>()
            .CreateLogger("Infrastructure.Messaging.Kafka.ConfigureTopics");

        if (kafkaSettings.CreateTopicsOnStartup)
            logger.LogWarning("Kafka:CreateTopicsOnStartup is deprecated. Remove it from configuration and rely on the Kafka provisioner/TopicCatalog for spec-driven topic governance.");

        if (!kafkaSettings.CreateTopicsOnStartup)
        {
            logger.LogInformation("Kafka topic creation is disabled. Use the Kafka provisioner/TopicCatalog to provision topics.");
            return;
        }

        if (environment.IsProduction())
        {
            logger.LogWarning("Kafka topic creation is dev-only and skipped because the environment is Production.");
            return;
        }

        logger.LogInformation("Creating Kafka topics from the generated TopicCatalog (dev-only).");
        await topicManager.EnsureTopicsCreatedAsync(appLifetime.ApplicationStopping);
    }
}
