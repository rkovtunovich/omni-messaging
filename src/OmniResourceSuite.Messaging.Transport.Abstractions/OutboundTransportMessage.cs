using System.Collections.ObjectModel;

namespace Infrastructure.Messaging.Transport.Abstractions;

public sealed record OutboundTransportMessage(
    Guid EventId,
    string ContractId,
    int ContractVersion,
    TransportBindingSnapshot Binding,
    string ContentType,
    IReadOnlyDictionary<string, string?> Headers,
    ReadOnlyMemory<byte> Payload)
{
    public string? OrderingKey { get; init; }

    public static OutboundTransportMessage Create(
        Guid eventId,
        string contractId,
        int contractVersion,
        TransportBindingSnapshot binding,
        string contentType,
        IReadOnlyDictionary<string, string?> headers,
        ReadOnlyMemory<byte> payload,
        string? orderingKey = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(contractId);
        ArgumentNullException.ThrowIfNull(binding);
        ArgumentException.ThrowIfNullOrWhiteSpace(contentType);
        ArgumentNullException.ThrowIfNull(headers);

        return new OutboundTransportMessage(
            eventId,
            contractId.Trim(),
            contractVersion,
            binding,
            contentType.Trim(),
            new ReadOnlyDictionary<string, string?>(
                new Dictionary<string, string?>(headers, StringComparer.OrdinalIgnoreCase)),
            payload)
        {
            OrderingKey = string.IsNullOrWhiteSpace(orderingKey) ? null : orderingKey
        };
    }
}
