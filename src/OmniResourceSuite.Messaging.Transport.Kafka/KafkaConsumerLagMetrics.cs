using System.Diagnostics.Metrics;

namespace Infrastructure.Messaging.Kafka;

/// <summary>
/// Emits Kafka consumer lag and backlog metrics from the shared lag store.
/// </summary>
public sealed class KafkaConsumerLagMetrics : IDisposable
{
    private readonly KafkaConsumerLagStore _store;
    private readonly Meter _meter;

    private readonly ObservableGauge<long> _lagGauge;
    private readonly ObservableGauge<long> _backlogGauge;

    public KafkaConsumerLagMetrics(KafkaConsumerLagStore store)
    {
        _store = store;
        _meter = new Meter(KafkaMetrics.MeterName);

        _lagGauge = _meter.CreateObservableGauge(
            KafkaMetrics.ConsumerGroupLag,
            ObserveLag,
            unit: "messages",
            description: "Current Kafka consumer group lag by topic.");

        _backlogGauge = _meter.CreateObservableGauge(
            KafkaMetrics.ConsumerGroupBacklog,
            ObserveBacklog,
            unit: "messages",
            description: "Current Kafka consumer group backlog across topics.");
    }

    public void Dispose()
    {
        _meter.Dispose();
    }

    private IEnumerable<Measurement<long>> ObserveLag()
    {
        var snapshot = _store.GetSnapshot();

        foreach (var lag in snapshot.LagByTopic)
        {
            yield return new Measurement<long>(
                lag.Lag,
                KeyValuePair.Create<string, object?>("group", KafkaTelemetry.NormalizeLabel(lag.GroupId)),
                KeyValuePair.Create<string, object?>("topic", KafkaTelemetry.NormalizeLabel(lag.Topic)));
        }
    }

    private IEnumerable<Measurement<long>> ObserveBacklog()
    {
        var snapshot = _store.GetSnapshot();

        foreach (var backlog in snapshot.BacklogByGroup)
        {
            yield return new Measurement<long>(
                backlog.Backlog,
                KeyValuePair.Create<string, object?>("group", KafkaTelemetry.NormalizeLabel(backlog.GroupId)));
        }
    }
}
