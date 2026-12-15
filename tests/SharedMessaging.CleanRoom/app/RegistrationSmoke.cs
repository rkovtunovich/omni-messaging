using CleanRoom.Synthetic;
using Core.Abstraction.Services;
using Infrastructure.Messaging.Abstraction;
using Infrastructure.Messaging.Kafka;
using Infrastructure.Messaging.Kafka.Configuration;
using Infrastructure.Messaging.Kafka.Configuration.Settings;
using Infrastructure.Messaging.Runtime.Envelopes;
using Infrastructure.Messaging.Runtime.Transport;
using Infrastructure.Messaging.Testing;
using Infrastructure.Messaging.Transport.Abstractions;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

internal static class RegistrationSmoke
{
    internal static async Task VerifyAsync()
    {
        var configuration = CreateKafkaConfiguration();

        var publisherOnly = new ServiceCollection();
        publisherOnly.AddDeterministicTestTransport(options => options.AddRoute(
            CleanRoomContractSupport.LogicalRoute,
            CleanRoomContractSupport.Destination));
        CleanRoomAssertions.Require(
            publisherOnly.Any(descriptor => descriptor.ServiceType == typeof(IEventPublisher)),
            "Publisher-only registration did not expose IEventPublisher.");
        CleanRoomAssertions.Require(
            publisherOnly.All(descriptor => descriptor.ServiceType != typeof(IInboundMessageProcessor)),
            "Publisher-only registration unexpectedly added inbound processing.");

        var consumerOnly = new ServiceCollection();
        consumerOnly.AddInboundMessageProcessing();
        CleanRoomAssertions.Require(
            consumerOnly.Any(descriptor => descriptor.ServiceType == typeof(IInboundMessageProcessor)),
            "Consumer-only registration did not add inbound processing.");
        CleanRoomAssertions.Require(
            consumerOnly.All(descriptor => descriptor.ServiceType != typeof(IEventPublisher)),
            "Consumer-only registration unexpectedly exposed IEventPublisher.");

        var combined = new ServiceCollection();
        combined.AddLogging();
        combined.AddSingleton<IKafkaCredentialSource>(new FixtureCredentials());
        combined.AddSingleton<IGuidGenerator, CleanRoomGuidGenerator>();
        combined.AddSingleton<IHostEnvironment>(new CleanRoomWorkflow.CleanRoomHostEnvironment());
        combined.AddEventEnvelopeProfile(CleanRoomContractSupport.EnvelopeProfile);
        combined.AddCleanRoomSyntheticContracts();
        var manifests = new SyntheticKafkaManifests();
        combined.AddSingleton<IKafkaTransportManifest>(manifests);
        combined.AddSingleton<IKafkaRecoveryManifest>(manifests);
        combined.AddMessaging(configuration);
        using var provider = combined.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateOnBuild = true,
            ValidateScopes = true
        });
        _ = provider.GetRequiredService<IEventPublisher>();
        _ = provider.GetRequiredService<IInboundMessageProcessor>();
        _ = provider.GetServices<IHostedService>()
            .Single(service => service is EventConsumerWorker);

        var kafkaSettings = configuration
            .GetRequiredSection(KafkaSettings.SectionName)
            .Get<KafkaSettings>()
            ?? throw new InvalidOperationException("Clean-room Kafka settings were not bound.");
        KafkaClientCapabilityValidator.Validate(kafkaSettings);

        var authenticated = await provider.GetRequiredService<KafkaClientConfigFactory>().CreateAdminClientConfigAsync(new KafkaSettings
        {
            BootstrapServers = "clean-room.invalid:9093",
            Security = new KafkaSecuritySettings { SaslUsername = "fixture-user", SaslPasswordSecret = "fixture-reference" }
        });
        CleanRoomAssertions.Require(authenticated.SaslUsername == "fixture-user" && authenticated.SaslPassword == "fixture-value",
            "The standalone Kafka adapter did not use the registered credential source.");
    }

    private sealed class FixtureCredentials : IKafkaCredentialSource
    {
        public Task<string?> ResolveAsync(string reference, CancellationToken cancellationToken)
            => Task.FromResult(reference == "fixture-reference" ? "fixture-value" : null);
    }

    internal static IConfiguration CreateKafkaConfiguration() =>
        new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["Kafka:BootstrapServers"] = "clean-room.invalid:9093",
                ["Kafka:StrictTopology"] = "true",
                ["Kafka:StrictEventId"] = "true",
                ["Kafka:Security:UseTls"] = "true",
                ["Kafka:Security:UseSasl"] = "false",
                ["Kafka:Security:AllowPlaintext"] = "false"
            })
            .Build();
}
