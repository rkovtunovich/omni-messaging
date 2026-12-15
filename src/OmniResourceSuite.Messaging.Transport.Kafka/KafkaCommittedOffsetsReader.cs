using Confluent.Kafka.Admin;

namespace Infrastructure.Messaging.Kafka;

// Explicit-partition inspection uses a consumer group context. Producer-backed admin clients
// in librdkafka 2.14.2-2.16.0 dereference a null group on coordinator-refresh errors (#5611).
internal sealed class KafkaCommittedOffsetsReader(
    ClientConfig configuration,
    Func<ConsumerConfig, IConsumer<Ignore, Ignore>> createConsumer)
{
    // The SDK's Config-to-Config constructors share their dictionary; copy entries explicitly.
    private readonly ClientConfig configurationSnapshot = new(
        configuration.ToDictionary(entry => entry.Key, entry => entry.Value, StringComparer.Ordinal));

    internal Task<List<ListConsumerGroupOffsetsResult>> ReadAsync(
        string group,
        TopicPartition[] partitions,
        ListConsumerGroupOffsetsOptions options,
        CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(group);
        var timeout = options.RequestTimeout
            ?? TimeSpan.FromMilliseconds(configurationSnapshot.SocketTimeoutMs ?? 60_000);
        if (timeout <= TimeSpan.Zero || timeout.TotalMilliseconds > int.MaxValue)
            throw new ArgumentOutOfRangeException(nameof(options), "Offset inspection requires a finite positive timeout.");
        var config = new ConsumerConfig(configurationSnapshot.ToDictionary(
            entry => entry.Key, entry => entry.Value, StringComparer.Ordinal))
        {
            GroupId = group,
            GroupProtocol = GroupProtocol.Classic,
            EnableAutoCommit = false,
            EnableAutoOffsetStore = false,
            AllowAutoCreateTopics = false,
            IsolationLevel = options.RequireStableOffsets is true
                ? IsolationLevel.ReadCommitted : IsolationLevel.ReadUncommitted,
        };
        ct.ThrowIfCancellationRequested();

        // Committed is a blocking SDK call. The monitoring caller owns and awaits this task.
        // Cancellation drains the bounded call before disposal; no detached native work remains.
        return Task.Run(() =>
        {
            ct.ThrowIfCancellationRequested();
            using var consumer = createConsumer(config);
            var offsets = consumer.Committed(partitions, timeout);
            ct.ThrowIfCancellationRequested();
            return new List<ListConsumerGroupOffsetsResult>
            {
                new()
                {
                    Group = group,
                    Partitions = [.. offsets.Select(offset =>
                        new TopicPartitionOffsetError(offset, new Error(ErrorCode.NoError)))],
                },
            };
        }, ct);
    }
}
