namespace Infrastructure.Messaging.Testing;

public static class DeterministicTestTransportServiceCollectionExtensions
{
    public static IServiceCollection AddDeterministicTestTransport(
        this IServiceCollection services,
        Action<DeterministicTestTransportOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        var options = new DeterministicTestTransportOptions();
        configure(options);
        var module = new DeterministicTestTransportBindingModule(options);

        services.AddMessagingRuntime();
        services.Replace(ServiceDescriptor.Singleton<IConsumerRetryAttemptStore, InMemoryConsumerRetryAttemptStore>());
        services.TryAddSingleton(options);
        services.TryAddSingleton(module);
        services.TryAddEnumerable(ServiceDescriptor.Singleton<ITransportBindingModule>(module));
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IEventRouteUsageSource>(module));
        services.TryAddSingleton<DeterministicTestTransport>();
        services.AddSingleton<ITransportAdapter>(provider =>
            provider.GetRequiredService<DeterministicTestTransport>());
        services.AddTransportPublishing(DeterministicTestTransportBindingModule.TransportName);

        return services;
    }
}
