namespace Infrastructure.Messaging.Outbox;

public sealed record OutboxBindingReference(
    TransportBindingSnapshot Binding,
    long ReferencingMessageCount);
