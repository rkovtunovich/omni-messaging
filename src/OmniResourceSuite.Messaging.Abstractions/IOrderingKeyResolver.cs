namespace Infrastructure.Messaging.Abstraction;

public interface IOrderingKeyResolver
{
    string? TryResolve(EventOrderingContext context);
}
