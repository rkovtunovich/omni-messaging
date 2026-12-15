using Infrastructure.Messaging.Runtime.Transport;

namespace Infrastructure.Messaging.Runtime.Publishing;

public sealed class TypedEventPublisher(
    IEventMessageFactory messageFactory,
    ITransportBindingCatalog bindingCatalog,
    ITransportAdapterRegistry adapterRegistry,
    TransportAdapterCapabilityValidator capabilityValidator) : IEventPublisher
{
    public Task PublishAsync<TEvent>(TEvent @event, CancellationToken ct = default)
        where TEvent : Contracts.Events.IEvent
    {
        ArgumentNullException.ThrowIfNull(@event);

        var message = messageFactory.Create(@event);
        var binding = bindingCatalog.Get(message.Binding);
        var adapter = adapterRegistry.Get(binding.TransportName);
        capabilityValidator.ValidateMessage(message, binding, adapter);

        return adapter.PublishAsync(message, ct);
    }
}
