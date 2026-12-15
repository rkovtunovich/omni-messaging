using System.Text.Json;
using CleanRoom.Synthetic;
using CleanRoom.Synthetic.Widgets;
using Core.Abstraction.Services;
using Infrastructure.Messaging.Abstraction;
using Infrastructure.Messaging.Idempotency;
using Infrastructure.Messaging.Outbox;
using Infrastructure.Messaging.Runtime.Catalogs;
using Infrastructure.Messaging.Runtime.Envelopes;
using Infrastructure.Messaging.Runtime.Transport;
using Infrastructure.Messaging.Serialization;
using Infrastructure.Messaging.Transport.Abstractions;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

internal static class CleanRoomWorkflow
{
    internal static async Task RunAsync(
        ICleanRoomTransportComposition transportComposition,
        BehavioralCompatibilityEvidence compatibility)
    {
        await using var connection = new SqliteConnection("Data Source=:memory:");
        await connection.OpenAsync();

        var configuration = CreateConfiguration();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<IHostEnvironment>(new CleanRoomHostEnvironment());
        var generator = new CleanRoomGuidGenerator();
        services.AddSingleton<IGuidGenerator>(generator);
        services.AddEventEnvelopeProfile(CleanRoomContractSupport.EnvelopeProfile);
        services.AddCleanRoomSyntheticContracts();
        services.AddEventContractCatalogs();
        services.AddEventSerialization(configuration);
        transportComposition.AddTransport(services, configuration);
        services.AddDbContext<CleanRoomDbContext>(options => options.UseSqlite(connection));
        services.AddEfCoreConsumerIdempotency<CleanRoomDbContext>(configuration);
        services.AddOutbox<CleanRoomDbContext>(configuration);
        services.AddSingleton<CleanRoomEventHandler>();
        services.AddSingleton<IEventDispatcher, CleanRoomEventDispatcher>();
        services.AddInboundMessageProcessing();

        await using var provider = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateOnBuild = true,
            ValidateScopes = true
        });

        await using (var scope = provider.CreateAsyncScope())
        {
            var dbContext = scope.ServiceProvider.GetRequiredService<CleanRoomDbContext>();
            await dbContext.Database.EnsureCreatedAsync();
        }
        await StartHostedServicesAsync(provider);
        compatibility.VerifyContractDimensions(
            transportComposition.TransportName,
            provider.GetRequiredService<EventEnvelopeProfile>(),
            provider.GetRequiredService<IEventSchemaCatalog>().Get(CleanRoomContractSupport.ContractId));

        var directlyPublished = CleanRoomContractSupport.CreateEvent("direct-publish");
        await provider.GetRequiredService<IEventPublisher>().PublishAsync(directlyPublished);
        CleanRoomAssertions.Require(
            transportComposition.WasPublished(provider, directlyPublished.EventId),
            $"Direct package-only publishing did not reach the {transportComposition.TransportName} transport.");

        var staged = CleanRoomContractSupport.CreateEvent("transactional-outbox");
        var outboxMessage = await StageOutboxAsync(provider, staged);
        var outbound = outboxMessage.ToTransportMessage(new JsonSerializerOptions(JsonSerializerDefaults.Web));
        VerifyBindingSnapshot(outboxMessage, outbound, staged, transportComposition.TransportName);
        VerifyEnvelope(outbound, staged);
        var inbound = InboundTransportMessage.Create(
            outbound.Binding.LogicalRoute,
            CleanRoomContractSupport.Subscription,
            outbound.Binding.Destination,
            TransportDeliveryIdentity.Create(
                transportComposition.TransportName,
                CleanRoomContractSupport.Subscription,
                outbound.Binding.Destination,
                "delivery-1"),
            outbound.Headers,
            outbound.Payload);
        var processor = provider.GetRequiredService<IInboundMessageProcessor>();
        var first = await processor.ProcessAsync(inbound);
        var duplicate = await processor.ProcessAsync(inbound with
        {
            DeliveryIdentity = TransportDeliveryIdentity.Create(
                transportComposition.TransportName,
                CleanRoomContractSupport.Subscription,
                outbound.Binding.Destination,
                "delivery-2")
        });

        CleanRoomAssertions.Require(
            first.Disposition is MessageDisposition.Complete,
            $"First inbound processing returned {first.Disposition}.");
        CleanRoomAssertions.Require(
            duplicate == MessageDispositionResult.Complete("duplicate"),
            $"Duplicate inbound processing returned {duplicate}.");
        VerifyHandledEvent(provider.GetRequiredService<CleanRoomEventHandler>(), staged);

        await using (var scope = provider.CreateAsyncScope())
        {
            var dbContext = scope.ServiceProvider.GetRequiredService<CleanRoomDbContext>();
            var processed = await dbContext.ProcessedMessages.SingleAsync();
            var persisted = await dbContext.OutboxMessages.SingleAsync();
            CleanRoomAssertions.Require(
                generator.Issued(processed.Id) && generator.Issued(persisted.OutboxId)
                && processed.Id != persisted.OutboxId && persisted.OutboxId == outboxMessage.OutboxId,
                "The stores must persist distinct host-generated IDs and preserve the original outbox ID.");
        }

        await StopHostedServicesAsync(provider);
    }

    private static void VerifyBindingSnapshot(
        OutboxMessage outboxMessage,
        OutboundTransportMessage outbound,
        WidgetChangedEvent staged,
        string transportName)
    {
        CleanRoomAssertions.Require(
            outboxMessage.EventId == staged.EventId
            && outboxMessage.State is OutboxMessageState.Pending
            && string.Equals(
                outboxMessage.LogicalRoute,
                CleanRoomContractSupport.LogicalRoute,
                StringComparison.Ordinal)
            && string.Equals(outboxMessage.TransportName, transportName, StringComparison.Ordinal)
            && outboxMessage.BindingVersion is "1"
            && string.Equals(
                outboxMessage.Destination,
                CleanRoomContractSupport.Destination,
                StringComparison.Ordinal),
            "The staged outbox row did not preserve its candidate binding snapshot.");
        CleanRoomAssertions.Require(
            outbound.EventId == staged.EventId
            && string.Equals(
                outbound.Binding.LogicalRoute,
                CleanRoomContractSupport.LogicalRoute,
                StringComparison.Ordinal)
            && string.Equals(outbound.Binding.TransportName, transportName, StringComparison.Ordinal)
            && outbound.Binding.BindingVersion is "1"
            && string.Equals(
                outbound.Binding.Destination,
                CleanRoomContractSupport.Destination,
                StringComparison.Ordinal),
            "The persisted binding snapshot did not round-trip into the outbound transport message.");
    }

    private static void VerifyEnvelope(
        OutboundTransportMessage outbound,
        WidgetChangedEvent staged)
    {
        var headers = CleanRoomContractSupport.EnvelopeProfile.Headers;
        CleanRoomAssertions.Require(
            string.Equals(Header(outbound, headers.ContentType), "application/json", StringComparison.Ordinal)
            && string.Equals(Header(outbound, headers.SchemaId), staged.SchemaId, StringComparison.Ordinal)
            && string.Equals(Header(outbound, headers.SchemaVersion), "1", StringComparison.Ordinal)
            && string.Equals(
                Header(outbound, headers.EventId),
                staged.EventId.ToString("D"),
                StringComparison.Ordinal)
            && string.Equals(
                Header(outbound, headers.CorrelationId),
                staged.CorrelationId,
                StringComparison.Ordinal),
            "The candidate envelope profile did not survive the outbox round trip.");
    }

    private static void VerifyHandledEvent(
        CleanRoomEventHandler handler,
        WidgetChangedEvent staged)
    {
        CleanRoomAssertions.Require(
            handler.Handled is [var handled]
            && handled.EventId == staged.EventId
            && handled.WidgetId == staged.WidgetId
            && handled.Mode == staged.Mode
            && handled.Quantity == staged.Quantity
            && string.Equals(handled.SchemaId, staged.SchemaId, StringComparison.Ordinal)
            && handled.Version == staged.Version
            && string.Equals(handled.EventType, staged.EventType, StringComparison.Ordinal)
            && string.Equals(handled.CorrelationId, staged.CorrelationId, StringComparison.Ordinal),
            "Generated JSON payload handling or event-ID idempotency changed incompatibly.");
    }

    private static string? Header(OutboundTransportMessage outbound, string name) =>
        outbound.Headers.TryGetValue(name, out var value) ? value : null;

    private static IConfiguration CreateConfiguration() =>
        new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["Outbox:Enabled"] = "true",
                ["Outbox:DispatchEnabled"] = "false",
                ["OmniEvents:Idempotency:Enabled"] = "true",
                ["OmniEvents:Idempotency:CleanupEnabled"] = "false",
                ["Kafka:BootstrapServers"] = "clean-room.invalid:9093",
                ["Kafka:StrictTopology"] = "true",
                ["Kafka:StrictEventId"] = "true",
                ["Kafka:Security:UseTls"] = "true",
                ["Kafka:Security:UseSasl"] = "false",
                ["Kafka:Security:AllowPlaintext"] = "false"
            })
            .Build();

    private static async Task<OutboxMessage> StageOutboxAsync(
        IServiceProvider provider,
        WidgetChangedEvent @event)
    {
        await using var scope = provider.CreateAsyncScope();
        var dbContext = scope.ServiceProvider.GetRequiredService<CleanRoomDbContext>();
        await using var transaction = await dbContext.Database.BeginTransactionAsync();
        await scope.ServiceProvider.GetRequiredService<IEventOutbox>().EnqueueAsync(@event);
        dbContext.OutboxMessages.Local.Single().EnqueueSequence = 1;
        await dbContext.SaveChangesAsync();
        await transaction.CommitAsync();

        return await dbContext.OutboxMessages.AsNoTracking().SingleAsync();
    }

    private static async Task StartHostedServicesAsync(IServiceProvider provider)
    {
        foreach (var hostedService in provider.GetServices<IHostedService>())
            await hostedService.StartAsync(CancellationToken.None);
    }

    private static async Task StopHostedServicesAsync(IServiceProvider provider)
    {
        foreach (var hostedService in provider.GetServices<IHostedService>().Reverse())
            await hostedService.StopAsync(CancellationToken.None);
    }

    internal sealed class CleanRoomHostEnvironment : IHostEnvironment
    {
        public string EnvironmentName { get; set; } = Environments.Development;

        public string ApplicationName { get; set; } = "shared-messaging-clean-room";

        public string ContentRootPath { get; set; } = AppContext.BaseDirectory;

        public Microsoft.Extensions.FileProviders.IFileProvider ContentRootFileProvider { get; set; } =
            new Microsoft.Extensions.FileProviders.NullFileProvider();
    }
}
