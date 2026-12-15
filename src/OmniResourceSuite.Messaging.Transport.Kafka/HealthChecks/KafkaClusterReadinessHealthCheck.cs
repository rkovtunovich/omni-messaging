using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace Infrastructure.Messaging.Kafka.HealthChecks;

public sealed class KafkaClusterReadinessHealthCheck(
    IOptions<KafkaSettings> kafkaOptions,
    IKafkaClusterReadinessProbe readinessProbe) : IHealthCheck
{
    private readonly KafkaSettings _kafkaSettings = kafkaOptions.Value;
    private readonly IKafkaClusterReadinessProbe _readinessProbe = readinessProbe;

    public async Task<HealthCheckResult> CheckHealthAsync(
        HealthCheckContext context,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(context);

        if (!RequiresKafka(_kafkaSettings))
            return HealthCheckResult.Healthy("Kafka readiness skipped because no producers or consumers are configured.");

        if (string.IsNullOrWhiteSpace(_kafkaSettings.BootstrapServers))
            return HealthCheckResult.Unhealthy("Kafka bootstrap servers are not configured.");

        var requestTimeout = _kafkaSettings.Monitoring.RequestTimeout > TimeSpan.Zero
            ? _kafkaSettings.Monitoring.RequestTimeout
            : TimeSpan.FromSeconds(10);

        try
        {
            var result = await _readinessProbe.ProbeAsync(_kafkaSettings, requestTimeout, cancellationToken);
            return result.BrokerCount > 0
                ? HealthCheckResult.Healthy(
                    $"Kafka brokers are reachable; brokers={result.BrokerCount}, topics={result.TopicCount}.")
                : HealthCheckResult.Unhealthy("Kafka metadata returned no brokers.");
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (InvalidOperationException)
        {
            return HealthCheckResult.Unhealthy("Kafka readiness configuration is invalid.");
        }
        catch (KafkaException)
        {
            return HealthCheckResult.Unhealthy("Kafka brokers are unavailable.");
        }
        catch (Exception)
        {
            return HealthCheckResult.Unhealthy("Kafka readiness probe failed.");
        }
    }

    private static bool RequiresKafka(KafkaSettings settings)
    {
        return settings.Producers.Count > 0 || settings.Consumers.Count > 0;
    }
}
