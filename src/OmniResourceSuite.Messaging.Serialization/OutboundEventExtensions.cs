using System.Globalization;
using Infrastructure.Messaging.Runtime.Envelopes;

namespace Infrastructure.Messaging.Serialization;

/// <summary>
/// Extension methods for normalizing outbound event envelopes.
/// </summary>
public static class OutboundTransportMessageExtensions
{
    /// <summary>
    /// Normalizes headers and content type metadata on an outbound event envelope.
    /// </summary>
    /// <param name="outboundEvent">The outbound event to normalize.</param>
    /// <param name="headerNames">Governed header names selected by solution composition.</param>
    /// <returns>An outbound event with normalized headers.</returns>
    public static OutboundTransportMessage WithNormalizedEnvelope(
        this OutboundTransportMessage outboundEvent,
        EventEnvelopeHeaderNames headerNames)
    {
        ArgumentNullException.ThrowIfNull(outboundEvent);
        ArgumentNullException.ThrowIfNull(headerNames);

        var normalizedContentType = EventCodecRegistry.NormalizeContentType(outboundEvent.ContentType);
        var headers = new Dictionary<string, string?>(outboundEvent.Headers, StringComparer.OrdinalIgnoreCase)
        {
            [headerNames.ContentType] = normalizedContentType,
            [headerNames.SchemaId] = outboundEvent.ContractId,
            [headerNames.SchemaVersion] = outboundEvent.ContractVersion.ToString(CultureInfo.InvariantCulture)
        };

        headers[headerNames.EventId] = outboundEvent.EventId.ToString("D");

        return OutboundTransportMessage.Create(
            outboundEvent.EventId,
            outboundEvent.ContractId,
            outboundEvent.ContractVersion,
            outboundEvent.Binding,
            normalizedContentType,
            headers,
            outboundEvent.Payload,
            outboundEvent.OrderingKey);
    }
}
