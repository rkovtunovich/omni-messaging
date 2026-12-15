using System.Text;
using Confluent.Kafka;
using Infrastructure.Messaging.Kafka;
using Infrastructure.Messaging.Kafka.Configuration;
using Infrastructure.Messaging.Kafka.Configuration.Settings;
using Infrastructure.Messaging.Runtime.Catalogs;
using Infrastructure.Messaging.Runtime.Transport;
using Infrastructure.Messaging.Testing;
using Infrastructure.Messaging.Transport.Abstractions;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using NSubstitute;

internal interface ICleanRoomTransportComposition
{
    string TransportName { get; }

    void AddTransport(IServiceCollection services, IConfiguration configuration);

    bool WasPublished(IServiceProvider provider, Guid eventId);
}

internal static class CleanRoomTransportCompositions
{
    internal static IReadOnlyList<ICleanRoomTransportComposition> All { get; } =
    [
        new DeterministicCleanRoomTransportComposition(),
        new KafkaCleanRoomTransportComposition()
    ];
}

internal sealed class DeterministicCleanRoomTransportComposition : ICleanRoomTransportComposition
{
    public string TransportName => DeterministicTestTransportBindingModule.TransportName;

    public void AddTransport(IServiceCollection services, IConfiguration configuration)
    {
        services.AddDeterministicTestTransport(options => options.AddRoute(
            CleanRoomContractSupport.LogicalRoute,
            CleanRoomContractSupport.Destination));
    }

    public bool WasPublished(IServiceProvider provider, Guid eventId) =>
        provider.GetRequiredService<DeterministicTestTransport>()
            .Pending
            .Any(delivery => delivery.Message.EventId == eventId);
}

internal sealed class KafkaCleanRoomTransportComposition : ICleanRoomTransportComposition
{
    private readonly List<Message<string, byte[]>> published = [];
    private readonly IProducer<string, byte[]> producer;

    public KafkaCleanRoomTransportComposition()
    {
        producer = Substitute.For<IProducer<string, byte[]>>();
        producer.ProduceAsync(
                Arg.Any<string>(),
                Arg.Any<Message<string, byte[]>>(),
                Arg.Any<CancellationToken>())
            .Returns(callInfo =>
            {
                published.Add(callInfo.ArgAt<Message<string, byte[]>>(1));
                return Task.FromResult(new DeliveryResult<string, byte[]>
                {
                    Status = PersistenceStatus.Persisted,
                    Topic = callInfo.ArgAt<string>(0)
                });
            });
    }

    public string TransportName => KafkaTransportBindingModule.TransportName;

    public void AddTransport(IServiceCollection services, IConfiguration configuration)
    {
        var manifest = new SyntheticKafkaManifests();
        var settings = configuration
            .GetRequiredSection(KafkaSettings.SectionName)
            .Get<KafkaSettings>()
            ?? throw new InvalidOperationException("Clean-room Kafka settings were not bound.");

        services.AddSingleton<IKafkaTransportManifest>(manifest);
        services.AddSingleton<IKafkaRecoveryManifest>(manifest);
        services.AddSingleton<ITransportBindingModule>(provider =>
            new KafkaTransportBindingModule(
                manifest,
                provider.GetRequiredService<IEventRouteCatalog>()));
        services.AddSingleton<ITransportAdapter>(provider => new EventPublisher(
            Options.Create(settings),
            provider.GetRequiredService<ILogger<EventPublisher>>(),
            new KafkaClientConfigFactory(
                provider.GetRequiredService<ILogger<KafkaClientConfigFactory>>()),
            provider.GetRequiredService<IEventRouteCatalog>(),
            manifest,
            _ => producer));
        services.AddTransportPublishing(KafkaTransportBindingModule.TransportName);
    }

    public bool WasPublished(IServiceProvider provider, Guid eventId)
    {
        var headerName = CleanRoomContractSupport.EnvelopeProfile.Headers.EventId;
        return published.Any(message => HasEventId(message, headerName, eventId));
    }

    private static bool HasEventId(
        Message<string, byte[]> message,
        string headerName,
        Guid eventId)
    {
        var headerValue = message.Headers?
            .LastOrDefault(header => string.Equals(header.Key, headerName, StringComparison.Ordinal))
            ?.GetValueBytes();
        return headerValue is not null
            && Guid.TryParse(Encoding.UTF8.GetString(headerValue), out var observed)
            && observed == eventId;
    }
}
