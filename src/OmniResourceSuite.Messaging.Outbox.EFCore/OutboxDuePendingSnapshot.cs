namespace Infrastructure.Messaging.Outbox;

internal sealed record OutboxDuePendingSnapshot(
    string LogicalRoute,
    string TransportName,
    string ContractId,
    int ContractVersion,
    string ContentType,
    long Count,
    DateTimeOffset OldestOccurredAtUtc);
