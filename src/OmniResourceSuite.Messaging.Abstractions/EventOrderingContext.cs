namespace Infrastructure.Messaging.Abstraction;

public sealed record EventOrderingContext(
    string LogicalRoute,
    string ContractId,
    int ContractVersion,
    object Event,
    OutboundTransportMessage Message,
    IReadOnlyDictionary<string, string?> Headers);
