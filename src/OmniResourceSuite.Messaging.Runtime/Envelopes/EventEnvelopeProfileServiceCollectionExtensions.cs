using Microsoft.Extensions.DependencyInjection;

namespace Infrastructure.Messaging.Runtime.Envelopes;

/// <summary>
/// Registers the single envelope profile selected by solution composition.
/// </summary>
public static class EventEnvelopeProfileServiceCollectionExtensions
{
    public static IServiceCollection AddEventEnvelopeProfile(
        this IServiceCollection services,
        EventEnvelopeProfile profile)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(profile);

        ServiceDescriptor[] registrations = [.. services.Where(
            descriptor => descriptor.ServiceType == typeof(EventEnvelopeProfile) && !descriptor.IsKeyedService)];

        if (registrations is [])
        {
            services.AddSingleton(profile);
            return services;
        }

        if (registrations is [{ ImplementationInstance: EventEnvelopeProfile existing }]
            && ProfilesAreEquivalent(existing, profile))
            return services;

        throw new InvalidOperationException(
            $"Envelope profile '{profile.Name}' conflicts with an existing EventEnvelopeProfile registration.");
    }

    private static bool ProfilesAreEquivalent(EventEnvelopeProfile left, EventEnvelopeProfile right)
    {
        return string.Equals(left.Name, right.Name, StringComparison.Ordinal)
            && left.Headers == right.Headers;
    }
}
