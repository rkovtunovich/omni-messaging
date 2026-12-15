namespace Infrastructure.Messaging.Kafka;

internal sealed class BufferedOffsetCommitter(
    ConsumerCommitOptions options,
    TimeProvider timeProvider,
    ILogger logger,
    string consumerName)
{
    private readonly Dictionary<TopicPartition, Offset> _pendingOffsets = new();
    private DateTimeOffset _lastCommitAt = timeProvider.GetUtcNow();
    private int _pendingMessageCount;

    public bool IsAutoCommitEnabled => options.EnableAutoCommit;

    public void Track(ConsumeResult<Ignore, byte[]> result)
    {
        if (options.EnableAutoCommit)
            return;

        var nextOffset = new Offset(result.Offset.Value + 1);

        if (_pendingOffsets.TryGetValue(result.TopicPartition, out var current))
        {
            if (current >= nextOffset)
                return;

            _pendingOffsets[result.TopicPartition] = nextOffset;
            _pendingMessageCount++;
            return;
        }

        _pendingOffsets[result.TopicPartition] = nextOffset;
        _pendingMessageCount++;
    }

    public IReadOnlyList<TopicPartitionOffset> FlushIfNeeded(IConsumer<Ignore, byte[]> consumer)
    {
        if (options.EnableAutoCommit)
            return [];

        if (_pendingMessageCount is 0)
            return [];

        if (_pendingMessageCount < options.BatchSize && !CommitIntervalElapsed())
            return [];

        return CommitOffsets(consumer);
    }

    public IReadOnlyList<TopicPartitionOffset> FlushAll(IConsumer<Ignore, byte[]> consumer)
    {
        if (options.EnableAutoCommit)
            return [];

        if (_pendingMessageCount is 0)
            return [];

        return CommitOffsets(consumer);
    }

    public void Clear()
    {
        _pendingOffsets.Clear();
        _pendingMessageCount = 0;
        _lastCommitAt = timeProvider.GetUtcNow();
    }

    private bool CommitIntervalElapsed()
    {
        if (options.Interval == TimeSpan.Zero)
            return false;

        var elapsed = timeProvider.GetUtcNow() - _lastCommitAt;
        return elapsed >= options.Interval;
    }

    private IReadOnlyList<TopicPartitionOffset> CommitOffsets(IConsumer<Ignore, byte[]> consumer)
    {
        var offsets = _pendingOffsets
            .Select(pair => new TopicPartitionOffset(pair.Key, pair.Value))
            .ToList();

        if (offsets is [])
            return [];

        try
        {
            consumer.Commit(offsets);
        }
        catch (KafkaException exception) when (exception.Error.IsError && !exception.Error.IsFatal)
        {
            KafkaTelemetry.RecordConsumerClientRetry(consumerName, ConsumerClientOperation.Commit);
            logger.LogWarning(
                exception,
                "[{Consumer}] commit batch failed with transient error; offsets will be retried on next flush.",
                consumerName);
            return [];
        }
        catch (ConsumeException exception) when (exception.Error.IsError && !exception.Error.IsFatal)
        {
            KafkaTelemetry.RecordConsumerClientRetry(consumerName, ConsumerClientOperation.Commit);
            logger.LogWarning(
                exception,
                "[{Consumer}] commit batch failed with transient consume error; offsets will be retried on next flush.",
                consumerName);
            return [];
        }

        logger.LogDebug(
            "[{Consumer}] committed {Count} partition offsets in batch (max batch size {BatchSize}, interval {Interval}).",
            consumerName,
            offsets.Count,
            options.BatchSize,
            options.Interval);

        _pendingOffsets.Clear();
        _pendingMessageCount = 0;
        _lastCommitAt = timeProvider.GetUtcNow();

        return offsets;
    }
}
