using System.Text.Json;
using Infrastructure.Messaging.Runtime.Envelopes;
using Infrastructure.Messaging.Serialization;

namespace Infrastructure.Messaging.Outbox;

/// <summary>
/// Represents a persisted outbound event and the immutable transport binding selected when it was staged.
/// </summary>
public sealed class OutboxMessage
{
    public Guid OutboxId { get; set; }

    public Guid EventId { get; set; }

    public DateTimeOffset OccurredAtUtc { get; set; }

    public long EnqueueSequence { get; set; }

    public string LogicalRoute { get; set; } = null!;

    public string TransportName { get; set; } = null!;

    public string BindingVersion { get; set; } = null!;

    public string Destination { get; set; } = null!;

    public string? OrderingKey { get; set; }

    public string ContractId { get; set; } = null!;

    public int ContractVersion { get; set; }

    public string ContentType { get; set; } = null!;

    public string Headers { get; set; } = string.Empty;

    public byte[] Payload { get; set; } = [];

    public OutboxMessageState State { get; set; } = OutboxMessageState.Pending;

    public int Attempts { get; set; }

    public string? LastError { get; set; }

    public DateTimeOffset? NextAttemptAtUtc { get; set; }

    public DateTimeOffset StateUpdatedAtUtc { get; set; }

    public Guid? LeaseId { get; set; }

    public static OutboxMessage FromTransportMessage(
        OutboundTransportMessage outbound,
        IGuidGenerator guidGenerator,
        EventEnvelopeHeaderNames headerNames)
    {
        ArgumentNullException.ThrowIfNull(outbound);
        ArgumentNullException.ThrowIfNull(guidGenerator);
        ArgumentNullException.ThrowIfNull(headerNames);

        var normalized = outbound.WithNormalizedEnvelope(headerNames);
        var now = DateTimeOffset.UtcNow;

        return new OutboxMessage
        {
            OutboxId = guidGenerator.Create(),
            EventId = normalized.EventId,
            OccurredAtUtc = now,
            LogicalRoute = normalized.Binding.LogicalRoute,
            TransportName = normalized.Binding.TransportName,
            BindingVersion = normalized.Binding.BindingVersion,
            Destination = normalized.Binding.Destination,
            OrderingKey = normalized.OrderingKey,
            ContractId = normalized.ContractId,
            ContractVersion = normalized.ContractVersion,
            ContentType = normalized.ContentType,
            Headers = JsonSerializer.Serialize(normalized.Headers),
            Payload = normalized.Payload.ToArray(),
            State = OutboxMessageState.Pending,
            Attempts = 0,
            NextAttemptAtUtc = now,
            StateUpdatedAtUtc = now
        };
    }

    public OutboundTransportMessage ToTransportMessage(JsonSerializerOptions serializerOptions)
    {
        ArgumentNullException.ThrowIfNull(serializerOptions);

        var headers = JsonSerializer.Deserialize<Dictionary<string, string?>>(Headers, serializerOptions)
            ?? new Dictionary<string, string?>(StringComparer.OrdinalIgnoreCase);
        var binding = TransportBindingSnapshot.Create(
            LogicalRoute,
            TransportName,
            BindingVersion,
            Destination);

        return OutboundTransportMessage.Create(
            EventId,
            ContractId,
            ContractVersion,
            binding,
            ContentType,
            headers,
            Payload,
            OrderingKey);
    }

    public void MarkDispatched()
    {
        State = OutboxMessageState.Dispatched;
        Attempts++;
        LastError = null;
        NextAttemptAtUtc = null;
        StateUpdatedAtUtc = DateTimeOffset.UtcNow;
        LeaseId = null;
    }

    public void MarkRetryableFailure(Exception exception, DateTimeOffset nextAttemptAtUtc)
    {
        State = OutboxMessageState.Pending;
        Attempts++;
        LastError = exception.Message;
        NextAttemptAtUtc = nextAttemptAtUtc;
        StateUpdatedAtUtc = DateTimeOffset.UtcNow;
        LeaseId = null;
    }

    public void MarkFailed(Exception exception)
    {
        State = OutboxMessageState.Failed;
        Attempts++;
        LastError = exception.Message;
        NextAttemptAtUtc = null;
        StateUpdatedAtUtc = DateTimeOffset.UtcNow;
        LeaseId = null;
    }

    public void MarkFailed(Exception exception, int? maxAttempts)
    {
        State = maxAttempts.HasValue && Attempts + 1 >= maxAttempts.Value
            ? OutboxMessageState.Failed
            : OutboxMessageState.Pending;

        Attempts++;
        LastError = exception.Message;
        NextAttemptAtUtc = State is OutboxMessageState.Pending ? DateTimeOffset.UtcNow : null;
        StateUpdatedAtUtc = DateTimeOffset.UtcNow;
        LeaseId = null;
    }

    public void ReleaseLease(DateTimeOffset releasedAtUtc)
    {
        State = OutboxMessageState.Pending;
        NextAttemptAtUtc = releasedAtUtc;
        StateUpdatedAtUtc = releasedAtUtc;
        LeaseId = null;
    }
}
