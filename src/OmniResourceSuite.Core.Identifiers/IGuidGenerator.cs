namespace Core.Abstraction.Services;

/// <summary>Supplies GUIDs for application and infrastructure operations.</summary>
public interface IGuidGenerator
{
    /// <summary>Creates a new, nonempty identifier.</summary>
    Guid Create();
}
