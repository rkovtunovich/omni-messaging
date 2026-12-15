using Infrastructure.Messaging.Kafka.Configuration.Settings;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;

namespace Infrastructure.Messaging.Kafka.HealthChecks;

/// <summary>
/// Health check that reports Kafka consumer lag and backlog threshold breaches.
/// </summary>
public sealed class KafkaConsumerLagHealthCheck(
    KafkaConsumerLagStore store,
    IOptions<KafkaSettings> kafkaOptions) : IHealthCheck
{
    private readonly KafkaConsumerLagStore _store = store;
    private readonly KafkaSettings _kafkaSettings = kafkaOptions.Value;

    public Task<HealthCheckResult> CheckHealthAsync(
        HealthCheckContext context,
        CancellationToken cancellationToken = default)
    {
        var monitoring = _kafkaSettings.Monitoring;
        if (!monitoring.Enabled)
            return Task.FromResult(HealthCheckResult.Healthy("Kafka lag monitoring is disabled."));

        if (_kafkaSettings.Consumers.Count is 0)
            return Task.FromResult(HealthCheckResult.Healthy("Kafka lag monitoring has no configured consumers."));

        var snapshot = _store.GetSnapshot();
        if (snapshot.CapturedAt == DateTimeOffset.MinValue)
            return Task.FromResult(HealthCheckResult.Healthy("Kafka lag monitoring has not yet sampled offsets."));

        var failures = new List<string>();

        foreach (var backlog in snapshot.BacklogByGroup)
        {
            var threshold = monitoring.ResolveBacklogThreshold(backlog.GroupId);
            if (threshold <= 0)
                continue;

            if (backlog.Backlog > threshold)
                failures.Add($"group {backlog.GroupId} backlog {backlog.Backlog} > {threshold}");
        }

        foreach (var lag in snapshot.LagByTopic)
        {
            var threshold = monitoring.ResolveLagThreshold(lag.GroupId);
            if (threshold <= 0)
                continue;

            if (lag.Lag > threshold)
                failures.Add($"group {lag.GroupId} topic {lag.Topic} lag {lag.Lag} > {threshold}");
        }

        if (failures.Count is 0)
            return Task.FromResult(HealthCheckResult.Healthy("Kafka consumer lag within thresholds."));

        return Task.FromResult(HealthCheckResult.Unhealthy(string.Join("; ", failures)));
    }
}
