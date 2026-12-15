// Event processing, dispatch, and failure handling for Kafka events.
namespace Infrastructure.Messaging.Kafka;

/// <inheritdoc />
public sealed partial class EventConsumer
{
    private async Task ProcessAsync(ConsumeResult<Ignore, byte[]> result, CancellationToken ct)
    {
        var headers = result.Message.Headers.ToDictionary();
        var contentType = headers.GetValue(_headerNames.ContentType);
        var schemaId = headers.GetValue(_headerNames.SchemaId);
        var schemaVersion = ParseSchemaVersion(headers.GetValue(_headerNames.SchemaVersion));
        if ((string.IsNullOrWhiteSpace(schemaId) || schemaVersion is null)
            && _payloadMetadataProbe.TryProbe(
                result.Message.Value,
                out var payloadSchemaId,
                out var payloadSchemaVersion))
        {
            if (string.IsNullOrWhiteSpace(schemaId))
                schemaId = payloadSchemaId;

            schemaVersion ??= payloadSchemaVersion;
        }

        var processingStarted = Stopwatch.GetTimestamp();

        using var activity = KafkaTelemetry.StartConsumerActivity(
            Name,
            result.Topic,
            result.Partition.Value,
            result.Offset.Value,
            headers,
            schemaId,
            schemaVersion,
            contentType,
            _headerNames.TraceParent);

        try
        {
            if (ShouldSkipUnconfiguredSchema(result.Topic, schemaId))
            {
                _logger.LogDebug(
                    "[{Consumer}] skipped unconfigured schema {SchemaId} on multiplexed topic {Topic}.",
                    Name,
                    schemaId,
                    result.Topic);

                await CompleteOffsetAsync(result, ct);
                RecordLag(result);
                KafkaTelemetry.RecordConsumerDuration(
                    Name,
                    result.Topic,
                    result.Partition.Value,
                    schemaId,
                    schemaVersion,
                    contentType,
                    ConsumerProcessingOutcome.Skipped,
                    processingStarted);
                KafkaTelemetry.CompleteActivity(activity, "skipped");
                return;
            }

            var logicalRoute = ResolveInboundRoute(result.Topic, schemaId);
            var deliveryIdentity = TransportDeliveryIdentity.Create(
                KafkaTransportBindingModule.TransportName,
                Name,
                result.Topic,
                $"{result.Partition.Value}:{result.Offset.Value}");
            var inboundMessage = InboundTransportMessage.Create(
                logicalRoute,
                Name,
                result.Topic,
                deliveryIdentity,
                headers,
                result.Message.Value);

            var disposition = await _inboundProcessor.ProcessAsync(inboundMessage, ct);
            await ApplyDispositionAsync(
                result,
                inboundMessage,
                disposition,
                headers,
                schemaId,
                schemaVersion,
                contentType,
                processingStarted,
                activity,
                ct);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (InboundProcessingHaltedException exception) when (exception.InnerException is not null)
        {
            System.Runtime.ExceptionServices.ExceptionDispatchInfo
                .Capture(exception.InnerException)
                .Throw();
            throw;
        }
        catch (InboundProcessingHaltedException)
        {
            throw;
        }
        catch (Exception exception)
        {
            await HandleFailureAsync(
                result,
                headers,
                contentType,
                schemaId,
                schemaVersion,
                processingStarted,
                activity,
                exception,
                null,
                ct);
        }
    }

    private async Task ApplyDispositionAsync(
        ConsumeResult<Ignore, byte[]> result,
        InboundTransportMessage inboundMessage,
        MessageDispositionResult disposition,
        IReadOnlyDictionary<string, string?> headers,
        string? schemaId,
        int? schemaVersion,
        string? contentType,
        long processingStarted,
        Activity? activity,
        CancellationToken ct)
    {
        switch (disposition.Disposition)
        {
            case MessageDisposition.Complete:
                await CompleteOffsetAsync(result, ct);
                RecordDispositionTelemetry(
                    result,
                    schemaId,
                    schemaVersion,
                    contentType,
                    processingStarted,
                    activity,
                    disposition.Outcome is "duplicate"
                        ? ConsumerProcessingOutcome.Skipped
                        : ConsumerProcessingOutcome.Success,
                    disposition.Exception);
                return;
            case MessageDisposition.Retry:
                var delay = disposition.RetryAfter ?? TimeSpan.FromSeconds(1);
                RecordDispositionTelemetry(
                    result,
                    schemaId,
                    schemaVersion,
                    contentType,
                    processingStarted,
                    activity,
                    ConsumerProcessingOutcome.Retry,
                    disposition.Exception);
                await Task.Delay(delay, ct);
                _consumer.Seek(result.TopicPartitionOffset);
                return;
            case MessageDisposition.DeadLetter:
                var category = MapFailureCategory(disposition.FailureCategory);
                try
                {
                    await DeadLetterAsync(result, category, headers, ResolveDeadLetterTopic(result.Topic), ct);
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception deadLetterException)
                {
                    var deadLetterFailure = _failureClassifier.Classify(deadLetterException);
                    if (!deadLetterFailure.IsTransient)
                        throw new InboundProcessingHaltedException(
                            deadLetterException.Message,
                            deadLetterException);

                    RecordDispositionTelemetry(
                        result,
                        schemaId,
                        schemaVersion,
                        contentType,
                        processingStarted,
                        activity,
                        ConsumerProcessingOutcome.Retry,
                        deadLetterException);
                    await Task.Delay(disposition.RetryAfter ?? TimeSpan.FromSeconds(1), ct);
                    _consumer.Seek(result.TopicPartitionOffset);
                    return;
                }

                try
                {
                    await _inboundProcessor.ConfirmDeadLetterAsync(inboundMessage, disposition, ct);
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception confirmationException)
                {
                    var confirmationFailure = _failureClassifier.Classify(confirmationException);
                    if (!confirmationFailure.IsTransient)
                    {
                        RecordHaltDiagnostics(result, confirmationException);
                        throw new InboundProcessingHaltedException(
                            confirmationException.Message,
                            confirmationException);
                    }

                    RecordDispositionTelemetry(
                        result,
                        schemaId,
                        schemaVersion,
                        contentType,
                        processingStarted,
                        activity,
                        ConsumerProcessingOutcome.Retry,
                        confirmationException);
                    await Task.Delay(disposition.RetryAfter ?? TimeSpan.FromSeconds(1), ct);
                    _consumer.Seek(result.TopicPartitionOffset);
                    return;
                }

                await CompleteOffsetAsync(result, ct);
                RecordDispositionTelemetry(
                    result,
                    schemaId,
                    schemaVersion,
                    contentType,
                    processingStarted,
                    activity,
                    ConsumerProcessingOutcome.DeadLettered,
                    disposition.Exception);
                return;
            case MessageDisposition.Halt:
                RecordDispositionTelemetry(
                    result,
                    schemaId,
                    schemaVersion,
                    contentType,
                    processingStarted,
                    activity,
                    ConsumerProcessingOutcome.Halted,
                    disposition.Exception);
                if (disposition.Exception is { } haltException)
                {
                    RecordHaltDiagnostics(result, haltException);
                    throw new InboundProcessingHaltedException(
                        $"Inbound processing halted: {disposition.Outcome}.",
                        haltException);
                }

                throw new InboundProcessingHaltedException(
                    $"Inbound processing halted: {disposition.Outcome}.");
            default:
                throw new ArgumentOutOfRangeException(
                    nameof(disposition),
                    disposition.Disposition,
                    "Unsupported inbound message disposition.");
        }
    }

    private void RecordDispositionTelemetry(
        ConsumeResult<Ignore, byte[]> result,
        string? schemaId,
        int? schemaVersion,
        string? contentType,
        long processingStarted,
        Activity? activity,
        ConsumerProcessingOutcome outcome,
        Exception? exception)
    {
        RecordLag(result);
        KafkaTelemetry.RecordConsumerDuration(
            Name,
            result.Topic,
            result.Partition.Value,
            schemaId,
            schemaVersion,
            contentType,
            outcome,
            processingStarted);
        KafkaTelemetry.CompleteActivity(activity, outcome.ToString(), exception);
    }

    private static ConsumerFailureCategory MapFailureCategory(string? category) => category switch
    {
        "unknown-schema" => ConsumerFailureCategory.UnknownSchema,
        "codec-mismatch" => ConsumerFailureCategory.CodecMismatch,
        "decode" => ConsumerFailureCategory.Decode,
        "validation" => ConsumerFailureCategory.Validation,
        "transient-infrastructure" => ConsumerFailureCategory.TransientInfrastructure,
        "idempotency-store-unavailable" => ConsumerFailureCategory.IdempotencyStoreUnavailable,
        "retry-store-unavailable" => ConsumerFailureCategory.RetryAttemptStoreUnavailable,
        _ => ConsumerFailureCategory.Handler
    };

    private void RecordHaltDiagnostics(
        ConsumeResult<Ignore, byte[]> result,
        Exception exception)
    {
        if (exception is IdempotencyStoreException idempotencyException)
        {
            var operation = idempotencyException.Message.Contains("mark-completed", StringComparison.Ordinal)
                ? "mark-completed"
                : idempotencyException.Message.Contains("mark-failed", StringComparison.Ordinal)
                    ? "mark-failed"
                    : "claim";
            LogIdempotencyStoreFailure(
                result,
                idempotencyException.InnerException ?? idempotencyException,
                operation);
            KafkaTelemetry.RecordConsumerIdempotencyStoreError(Name, result.Topic);
            return;
        }

        if (exception is not RetryAttemptStoreException retryException)
            return;

        KafkaTelemetry.RecordConsumerRetryAttempt(
            Name,
            result.Topic,
            ConsumerRetryAttemptOutcome.StoreError,
            false);
        _logger.LogError(
            retryException.InnerException ?? retryException,
            "[{Consumer}] retry-attempt store increment failed for {Topic} partition {Partition} offset {Offset}.",
            Name,
            result.Topic,
            result.Partition.Value,
            result.Offset.Value);
    }

    private sealed class InboundProcessingHaltedException : InvalidOperationException
    {
        public InboundProcessingHaltedException(string message)
            : base(message)
        {
        }

        public InboundProcessingHaltedException(string message, Exception innerException)
            : base(message, innerException)
        {
        }
    }

    private bool ShouldSkipUnconfiguredSchema(string topic, string? schemaId)
    {
        if (string.IsNullOrWhiteSpace(schemaId) || _configuredSchemaIds.Contains(schemaId))
            return false;

        return _routeCatalog.TryGetRouteForSchema(schemaId, out _)
            && _transportManifest.SchemaDestinations.TryGetValue(schemaId, out var destination)
            && string.Equals(destination, topic, StringComparison.Ordinal);
    }

    private string ResolveInboundRoute(string destination, string? schemaId)
    {
        if (!string.IsNullOrWhiteSpace(schemaId)
            && _routeCatalog.TryGetRouteForSchema(schemaId, out var route))
        {
            if (!_transportManifest.SchemaDestinations.TryGetValue(schemaId, out var expectedDestination)
                || !string.Equals(expectedDestination, destination, StringComparison.Ordinal))
                throw new InboundProcessingHaltedException(
                    $"Contract '{schemaId}' is not bound to Kafka destination '{destination}'.");

            return route;
        }

        string[] candidateRoutes =
        [
            .. _transportManifest.SchemaDestinations
                .Where(binding => string.Equals(binding.Value, destination, StringComparison.Ordinal))
                .Select(binding => _routeCatalog.TryGetRouteForSchema(binding.Key, out var candidate) ? candidate : null)
                .OfType<string>()
                .Distinct(StringComparer.OrdinalIgnoreCase)
                .Take(2)
        ];

        return candidateRoutes switch
        {
            [var candidateRoute] => candidateRoute,
            [] => throw new InboundProcessingHaltedException(
                $"Kafka destination '{destination}' is not bound to a registered logical route."),
            _ => throw new InboundProcessingHaltedException(
                $"Kafka destination '{destination}' is bound to multiple logical routes; the inbound contract cannot be resolved safely.")
        };
    }

    private async Task<bool> TryHandleIdempotencyClaimAsync(
        ConsumeResult<Ignore, byte[]> result,
        IdempotencyClaim? idempotencyClaim,
        string? schemaId,
        int? schemaVersion,
        string? contentType,
        long processingStarted,
        Activity? activity,
        CancellationToken ct)
    {
        if (idempotencyClaim is { Status: IdempotencyClaimStatus.AlreadyProcessed or IdempotencyClaimStatus.PreviouslyFailed })
        {
            LogIdempotencySkip(result, idempotencyClaim);
            await CompleteOffsetAsync(result, ct);

            RecordLag(result);
            KafkaTelemetry.RecordConsumerDuration(
                Name,
                result.Topic,
                result.Partition.Value,
                schemaId,
                schemaVersion,
                contentType,
                ConsumerProcessingOutcome.Skipped,
                processingStarted);
            KafkaTelemetry.CompleteActivity(activity, "skipped");
            return true;
        }

        if (idempotencyClaim is not { Status: IdempotencyClaimStatus.InProgressOther })
            return false;

        var delay = CalculateIdempotencyBackoff(idempotencyClaim);
        LogIdempotencyBackoff(result, idempotencyClaim, delay);

        KafkaTelemetry.RecordConsumerDuration(
            Name,
            result.Topic,
            result.Partition.Value,
            schemaId,
            schemaVersion,
            contentType,
            ConsumerProcessingOutcome.Retry,
            processingStarted);
        KafkaTelemetry.CompleteActivity(activity, ConsumerProcessingOutcome.Retry.ToString());
        await Task.Delay(delay, ct);
        _consumer.Seek(result.TopicPartitionOffset);
        return true;
    }

    private async Task HandleFailureAsync(
        ConsumeResult<Ignore, byte[]> result,
        IReadOnlyDictionary<string, string?> headers,
        string? contentType,
        string? schemaId,
        int? schemaVersion,
        long processingStarted,
        Activity? activity,
        Exception exception,
        IdempotencyClaim? idempotencyClaim,
        CancellationToken ct)
    {
        var failure = _failureClassifier.Classify(exception);
        var attempt = await ResolveFailureAttemptAsync(result, failure, schemaId, schemaVersion, contentType, ct);
        var context = new ConsumerFailureContext(
            Name,
            result.Topic,
            result.Partition.Value,
            result.Offset.Value,
            failure,
            exception,
            headers,
            result.Message.Value ?? ReadOnlyMemory<byte>.Empty,
            attempt,
            _maxProcessingAttempts);

        var action = await _failurePolicy.DecideAsync(context, ct);

        switch (action)
        {
            case ConsumerFailureAction.Retry:
                var retryDelay = _transientConsumeDelay(attempt);

                KafkaTelemetry.RecordConsumerDuration(
                    Name,
                    result.Topic,
                    result.Partition.Value,
                    schemaId,
                    schemaVersion,
                    contentType,
                    ConsumerProcessingOutcome.Retry,
                    processingStarted);
                KafkaTelemetry.CompleteActivity(activity, ConsumerProcessingOutcome.Retry.ToString(), exception);
                RecordLag(result);
                _logger.LogWarning(
                    exception,
                    "[{Consumer}] retrying message from {Topic} partition {Partition} offset {Offset} after attempt {Attempt}/{MaxProcessingAttempts}; delaying for {Delay} before seek.",
                    Name,
                    result.Topic,
                    result.Partition.Value,
                    result.Offset.Value,
                    attempt,
                    _maxProcessingAttempts,
                    retryDelay);
                await Task.Delay(retryDelay, ct);
                _consumer.Seek(result.TopicPartitionOffset);
                return;
            case ConsumerFailureAction.DeadLetter:
                var deadLetterTopic = ResolveDeadLetterTopic(result.Topic);
                _logger.LogError(
                    exception,
                    "[{Consumer}] routing message from {Topic} partition {Partition} offset {Offset} to {DeadLetterTopic} after attempt {Attempt}/{MaxProcessingAttempts} (failure category: {Category}).",
                    Name,
                    result.Topic,
                    result.Partition.Value,
                    result.Offset.Value,
                    deadLetterTopic,
                    attempt,
                    _maxProcessingAttempts,
                    failure.Category);
                await DeadLetterAsync(result, failure.Category, headers, deadLetterTopic, ct);
                await MarkIdempotencyFailedAsync(result, idempotencyClaim, failure, ct);
                KafkaTelemetry.RecordConsumerDuration(
                    Name,
                    result.Topic,
                    result.Partition.Value,
                    schemaId,
                    schemaVersion,
                    contentType,
                    ConsumerProcessingOutcome.DeadLettered,
                    processingStarted);
                KafkaTelemetry.CompleteActivity(activity, ConsumerProcessingOutcome.DeadLettered.ToString(), exception);
                RecordLag(result);
                await CompleteOffsetAsync(result, ct);
                return;
            case ConsumerFailureAction.Halt:
                KafkaTelemetry.RecordConsumerDuration(
                    Name,
                    result.Topic,
                    result.Partition.Value,
                    schemaId,
                    schemaVersion,
                    contentType,
                    ConsumerProcessingOutcome.Halted,
                    processingStarted);
                KafkaTelemetry.CompleteActivity(activity, ConsumerProcessingOutcome.Halted.ToString(), exception);
                throw exception;
            default:
                throw new ArgumentOutOfRangeException(nameof(action), action, "Unsupported consumer failure action.");
        }
    }

    private void RecordLag(ConsumeResult<Ignore, byte[]> result)
    {
        try
        {
            var watermarks = _consumer.GetWatermarkOffsets(result.TopicPartition);

            if (watermarks.High == Offset.Unset)
                return;

            var high = watermarks.High.Value;
            var lag = Math.Max(0, high - (result.Offset.Value + 1));

            KafkaTelemetry.RecordConsumerLag(Name, result.Topic, result.Partition.Value, lag);
        }
        catch (Exception exception)
        {
            _logger.LogDebug(
                exception,
                "[{Consumer}] failed to record lag for {Topic} partition {Partition}.",
                Name,
                result.Topic,
                result.Partition.Value);
        }
    }

    private static int? ParseSchemaVersion(string? raw)
    {
        if (int.TryParse(raw, out var parsed))
            return parsed;

        return null;
    }
}
