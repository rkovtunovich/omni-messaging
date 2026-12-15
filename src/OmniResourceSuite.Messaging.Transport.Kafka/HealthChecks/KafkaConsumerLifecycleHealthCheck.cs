using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace Infrastructure.Messaging.Kafka.HealthChecks;

public sealed class KafkaConsumerLifecycleHealthCheck(
    KafkaConsumerLifecycleStore lifecycleStore) : IHealthCheck
{
    private readonly KafkaConsumerLifecycleStore _lifecycleStore = lifecycleStore;

    public Task<HealthCheckResult> CheckHealthAsync(
        HealthCheckContext context,
        CancellationToken cancellationToken = default)
    {
        var snapshots = _lifecycleStore.GetSnapshots();
        if (snapshots.Count is 0)
        {
            return Task.FromResult(
                HealthCheckResult.Healthy("No supervised Kafka consumers have reported lifecycle state."));
        }

        var degraded = snapshots
            .Where(snapshot => snapshot.State is not KafkaConsumerLifecycleState.Running)
            .ToArray();

        if (degraded.Length is 0)
        {
            return Task.FromResult(
                HealthCheckResult.Healthy("All supervised Kafka consumers are running."));
        }

        var description = string.Join(
            "; ",
            degraded.Select(snapshot =>
                $"{snapshot.ConsumerName}={snapshot.State}({snapshot.FailureCategory}, attempt {snapshot.RestartAttempt})"));

        return Task.FromResult(
            HealthCheckResult.Unhealthy($"One or more supervised Kafka consumers are degraded: {description}."));
    }
}
