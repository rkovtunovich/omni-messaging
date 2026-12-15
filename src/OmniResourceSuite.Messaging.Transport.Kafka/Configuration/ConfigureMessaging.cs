using Infrastructure.Messaging.Kafka.HealthChecks;
using Infrastructure.Messaging.Runtime.Transport;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;

namespace Infrastructure.Messaging.Kafka.Configuration;

/// <summary>
/// Service collection extensions for Kafka messaging components.
/// </summary>
public static class ConfigureMessaging
{
    /// <summary>
    /// Registers core messaging services, codecs, and validation helpers.
    /// </summary>
    /// <param name="services">The service collection to configure.</param>
    /// <param name="configuration">The configuration root used to bind settings.</param>
    /// <returns>The updated service collection.</returns>
    public static IServiceCollection AddMessagingCore(this IServiceCollection services, IConfiguration configuration)
        => services.AddMessagingCore(configuration, static _ => { });

    /// <summary>
    /// Registers core messaging services and metrics using explicit registration options.
    /// </summary>
    /// <param name="services">The service collection to configure.</param>
    /// <param name="configuration">The configuration root used to bind settings.</param>
    /// <param name="configure">Configures registration choices before any messaging services are added.</param>
    /// <returns>The updated service collection.</returns>
    public static IServiceCollection AddMessagingCore(
        this IServiceCollection services, IConfiguration configuration, Action<MessagingRegistrationOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configuration);
        ArgumentNullException.ThrowIfNull(configure);

        var options = new MessagingRegistrationOptions();
        configure(options);
        var tracingMode = options.GetValidatedTracingMode();

        var createTopicsOnStartupSection = configuration.GetSection($"{KafkaSettings.SectionName}:CreateTopicsOnStartup");
        var applyConsumerPolicy = BindConsumerPolicy(services, configuration);

        AddMessagingTelemetryRegistration(services, tracingMode);
        services.AddEventContractCatalogs();
        services.AddKafkaManifests();
        services.TryAddEnumerable(
            ServiceDescriptor.Singleton<ITransportBindingModule, KafkaTransportBindingModule>());
        services.AddEventSerialization(configuration);
        services.TryAddEnumerable(
            ServiceDescriptor.Singleton<IEventRouteUsageSource, KafkaConfiguredRouteUsageSource>());

        services.AddOptions<KafkaSettings>()
            .Bind(configuration.GetSection(KafkaSettings.SectionName))
            .PostConfigure<IHostEnvironment>((settings, environment) =>
            {
                settings.StrictTopology ??= environment.IsProduction();
                settings.StrictEventId ??= environment.IsProduction();
                if (settings.CommitBatchSize is not null)
                    settings.ConsumerDefaults.CommitBatchSize = settings.CommitBatchSize.Value;

                if (settings.CommitIntervalMs is not null)
                    settings.ConsumerDefaults.CommitIntervalMs = settings.CommitIntervalMs.Value;

                applyConsumerPolicy(settings.Consumers);
                KafkaClientCapabilityValidator.Validate(settings);

                if (environment.IsProduction() && createTopicsOnStartupSection.Value is not null)
                    throw new InvalidOperationException("Kafka:CreateTopicsOnStartup is deprecated and must be removed from production configuration. Use the Kafka provisioner/TopicCatalog for spec-driven topic governance instead.");
            });

        services.AddOptions<IdempotencyOptions>()
            .Bind(configuration.GetSection("OmniEvents:Idempotency"));

        services.TryAddSingleton<IKafkaTopologyValidator, KafkaTopologyValidator>();
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, KafkaTopologyValidationHostedService>());
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, IdempotencyValidationHostedService>());
        services.TryAddSingleton<TimeProvider>(TimeProvider.System);
        services.AddSingleton<KafkaClientConfigFactory>();
        services.TryAddSingleton<KafkaConsumerLifecycleStore>();
        services.AddSingleton<ITopicManager, TopicManager>();
        services.TryAddSingleton<IConsumerIdempotencyStore, NullConsumerIdempotencyStore>();
        services.TryAddSingleton<IConsumerRetryAttemptStore, UnavailableConsumerRetryAttemptStore>();
        services.TryAddSingleton<IIdempotencyKeyResolver, NullIdempotencyKeyResolver>();
        services.AddSingleton<IConsumerFailureClassifier, ConsumerFailureClassifier>();
        services.Replace(ServiceDescriptor.Singleton<IInboundFailureClassifier, KafkaInboundFailureClassifier>());
        services.Replace(ServiceDescriptor.Singleton<IInboundProcessingPolicyResolver, KafkaInboundProcessingPolicyResolver>());
        services.Replace(ServiceDescriptor.Singleton<IEventDispatchOptionsResolver, KafkaEventDispatchOptionsResolver>());
        services.Replace(ServiceDescriptor.Singleton<IConsumerIdempotencyOptionsResolver, KafkaConsumerIdempotencyOptionsResolver>());
        services.AddSingleton<IConsumerFailurePolicy, ConsumerFailurePolicy>();
        services.AddSingleton<IEventHandlerInvokerCache, EventHandlerInvokerCache>();
        services.AddSingleton<IDeadLetterQueueProducer>(sp => new KafkaDeadLetterQueueProducer(
            sp.GetRequiredService<IOptions<KafkaSettings>>(),
            sp.GetRequiredService<ILogger<KafkaDeadLetterQueueProducer>>(),
            sp.GetRequiredService<KafkaClientConfigFactory>(),
            sp.GetRequiredService<EventEnvelopeProfile>(),
            sp.GetService<IOptions<JsonSerializerOptions>>()));
        services.AddSingleton<IAsyncPolicy>(CreateHandlerRetryPolicy);

        return services;
    }

    private static void AddMessagingTelemetryRegistration(IServiceCollection services, MessagingTracingMode tracingMode)
    {
        ArgumentNullException.ThrowIfNull(services);

        var telemetry = services.AddOpenTelemetry()
            .WithMetrics(metrics => metrics
                .AddMeter(KafkaMetrics.MeterName)
                .AddMeter(MessagingTelemetry.Runtime.MeterName)
                .AddMeter(MessagingTelemetry.Outbox.MeterName)
                .AddMeter(AsyncApiEventTelemetry.MeterName));

        if (tracingMode is MessagingTracingMode.Enabled)
            telemetry.WithTracing(tracing => tracing
                .AddSource(KafkaTelemetry.ActivitySourceName)
                .AddSource(MessagingTelemetry.Runtime.ActivitySourceName)
                .AddSource(MessagingTelemetry.Outbox.ActivitySourceName));
    }

    /// <summary>
    /// Binds a host policy once from the first Kafka registration's configuration.
    /// Register before messaging core or consuming. The policy runs on each freshly bound
    /// consumer list before validation and factory registration.
    /// </summary>
    public static IServiceCollection AddKafkaConsumerPolicy(
        this IServiceCollection services, Func<IConfiguration, Action<IList<ConsumerSettings>>> bind)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(bind);

        var existing = FindConsumerPolicy(services);
        if (existing is null)
            services.AddSingleton(new ConsumerPolicyRegistration(bind));
        else if (existing.Bind != bind)
            throw new InvalidOperationException("Register a single Kafka consumer policy before messaging core or consuming.");

        return services;
    }

    private static ConsumerPolicyRegistration? FindConsumerPolicy(IServiceCollection services)
        => services.SingleOrDefault(descriptor => descriptor.ServiceType == typeof(ConsumerPolicyRegistration))
            ?.ImplementationInstance as ConsumerPolicyRegistration;

    private static Action<IList<ConsumerSettings>> BindConsumerPolicy(
        IServiceCollection services, IConfiguration configuration)
    {
        var registration = FindConsumerPolicy(services);
        if (registration is null)
        {
            registration = new ConsumerPolicyRegistration(static _ => static _ => { });
            services.AddSingleton(registration);
        }

        return registration.GetOrBind(configuration);
    }

    private sealed class ConsumerPolicyRegistration(Func<IConfiguration, Action<IList<ConsumerSettings>>> bind)
    {
        private Action<IList<ConsumerSettings>>? _apply;

        public Func<IConfiguration, Action<IList<ConsumerSettings>>> Bind { get; } = bind;

        public Action<IList<ConsumerSettings>> GetOrBind(IConfiguration configuration)
            => _apply ??= Bind(configuration);
    }

    /// <summary>
    /// Registers the Kafka event publisher implementation.
    /// </summary>
    /// <param name="services">The service collection to configure.</param>
    /// <returns>The updated service collection.</returns>
    public static IServiceCollection AddPublishing(this IServiceCollection services)
    {
        services.TryAddEnumerable(
            ServiceDescriptor.Singleton<ITransportAdapter, EventPublisher>());
        services.TryAddSingleton(provider => provider
            .GetServices<ITransportAdapter>()
            .OfType<EventPublisher>()
            .Single());
        services.AddTransportPublishing(KafkaTransportBindingModule.TransportName);

        return services;
    }

    /// <summary>
    /// Registers a no-op publisher and removes any existing publisher registrations.
    /// </summary>
    /// <param name="services">The service collection to configure.</param>
    /// <returns>The updated service collection.</returns>
    public static IServiceCollection AddNoOpPublishing(this IServiceCollection services)
    {
        services.RemoveAll<IEventPublisher>();
        services.RemoveAll<EventPublisher>();

        var kafkaAdapters = services
            .Where(descriptor =>
                descriptor.ServiceType == typeof(ITransportAdapter)
                && descriptor.ImplementationType == typeof(EventPublisher))
            .ToArray();
        foreach (var descriptor in kafkaAdapters)
            services.Remove(descriptor);

        services.RemoveTransportPublishing(KafkaTransportBindingModule.TransportName);
        services.TryAddSingleton<NoOpPublisher>();
        services.AddSingleton<IEventPublisher>(provider => provider.GetRequiredService<NoOpPublisher>());

        return services;
    }

    /// <summary>
    /// Registers Kafka consumer services and hosted worker to start them.
    /// </summary>
    /// <param name="services">The service collection to configure.</param>
    /// <param name="configuration">The configuration root used to bind settings.</param>
    /// <returns>The updated service collection.</returns>
    public static IServiceCollection AddConsuming(this IServiceCollection services, IConfiguration configuration)
    {
        services.TryAddSingleton<KafkaConsumerLifecycleStore>();
        services.AddSingleton<IEventDispatcher, EventDispatcher>();
        services.AddInboundMessageProcessing();

        var kafkaSettings = configuration.GetSection(KafkaSettings.SectionName).Get<KafkaSettings>()
            ?? new KafkaSettings();
        var applyConsumerPolicy = BindConsumerPolicy(services, configuration);
        applyConsumerPolicy(kafkaSettings.Consumers);
        KafkaClientCapabilityValidator.Validate(kafkaSettings);

        foreach (var c in kafkaSettings.Consumers)
        {
            services.AddSingleton<IEventConsumerFactory>(sp => new EventConsumerFactory(c, sp));
            services.AddSingleton<IEventConsumer>(sp => EventConsumerFactory.CreateConsumer(c, sp));
        }

        services.AddHealthChecks()
            .AddCheck<KafkaConsumerLifecycleHealthCheck>("kafka-consumer-lifecycle", tags: new[] { "ready" });
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, EventConsumerWorker>());

        return services;
    }

    /// <summary>
    /// Registers both publishing and consuming Kafka messaging services.
    /// </summary>
    /// <param name="services">The service collection to configure.</param>
    /// <param name="configuration">The configuration root used to bind settings.</param>
    /// <returns>The updated service collection.</returns>
    public static IServiceCollection AddMessaging(this IServiceCollection services, IConfiguration configuration)
        => services.AddMessaging(configuration, static _ => { });

    /// <summary>
    /// Registers publishing and consuming Kafka services using the same options as core registration.
    /// </summary>
    /// <param name="services">The service collection to configure.</param>
    /// <param name="configuration">The configuration root used to bind settings.</param>
    /// <param name="configure">Configures registration choices before any messaging services are added.</param>
    /// <returns>The updated service collection.</returns>
    public static IServiceCollection AddMessaging(
        this IServiceCollection services, IConfiguration configuration, Action<MessagingRegistrationOptions> configure)
    {
        services
            .AddMessagingCore(configuration, configure)
            .AddPublishing()
            .AddConsuming(configuration);

        return services;
    }

    /// <summary>
    /// Registers Kafka consumer lag monitoring and health checks.
    /// </summary>
    /// <param name="services">The service collection to configure.</param>
    /// <returns>The updated service collection.</returns>
    public static IServiceCollection AddKafkaConsumerMonitoring(this IServiceCollection services)
    {
        services.TryAddSingleton<IKafkaAdminClientFactory, KafkaAdminClientFactory>();
        services.TryAddSingleton<KafkaConsumerLagStore>();
        services.TryAddSingleton<KafkaConsumerLagMetrics>();
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, KafkaConsumerLagMonitor>());

        services.AddHealthChecks()
            .AddCheck<KafkaConsumerLagHealthCheck>("kafka-consumer-lag", tags: new[] { "ready" });

        return services;
    }

    /// <summary>
    /// Registers a bounded Kafka bootstrap readiness check separate from consumer lag monitoring.
    /// </summary>
    /// <param name="services">The service collection to configure.</param>
    /// <returns>The updated service collection.</returns>
    public static IServiceCollection AddKafkaClusterReadinessCheck(this IServiceCollection services)
    {
        services.TryAddSingleton<IKafkaClusterReadinessProbe, KafkaClusterReadinessProbe>();

        services.AddHealthChecks()
            .AddCheck<KafkaClusterReadinessHealthCheck>("kafka-cluster", tags: new[] { "ready" });

        return services;
    }

    private static IAsyncPolicy CreateHandlerRetryPolicy(IServiceProvider provider)
    {
        var classifier = provider.GetRequiredService<IConsumerFailureClassifier>();
        var logger = provider.GetRequiredService<ILogger<EventDispatcher>>();
        return Policy
            .Handle<Exception>(exception => classifier.Classify(exception).IsTransient)
            .WaitAndRetryAsync(
                retryCount: 3,
                sleepDurationProvider: attempt => TimeSpan.FromSeconds(Math.Pow(2, attempt - 1))
                    + TimeSpan.FromMilliseconds(Random.Shared.Next(50, 250)),
                onRetryAsync: (exception, delay, attempt, _) =>
                {
                    logger.LogWarning(
                        exception,
                        "Transient handler failure; retrying attempt {Attempt} in {Delay}.",
                        attempt,
                        delay);

                    return Task.CompletedTask;
                });
    }
}
