using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata.Builders;

namespace Infrastructure.Messaging.Idempotency;

/// <summary>
/// Entity Framework model builder extensions for consumer idempotency storage.
/// </summary>
public static class IdempotencyModelBuilderExtensions
{
    /// <summary>
    /// Configures the consumer idempotency entity using a <see cref="ModelBuilder"/>.
    /// </summary>
    /// <param name="modelBuilder">The model builder to configure.</param>
    public static void ConfigureConsumerIdempotency(this ModelBuilder modelBuilder)
    {
        ArgumentNullException.ThrowIfNull(modelBuilder);

        ConfigureConsumerIdempotency(modelBuilder.Entity<ProcessedMessageEntity>());
    }

    /// <summary>
    /// Configures the consumer idempotency entity using an entity type builder.
    /// </summary>
    /// <param name="builder">The entity type builder to configure.</param>
    public static void ConfigureConsumerIdempotency(this EntityTypeBuilder<ProcessedMessageEntity> builder)
    {
        ArgumentNullException.ThrowIfNull(builder);

        builder.ToTable("processed_messages");
        builder.HasKey(message => message.Id);
        builder.Property(message => message.Scope).IsRequired().HasMaxLength(128);
        builder.Property(message => message.Key).IsRequired().HasMaxLength(128);
        builder.Property(message => message.State).HasConversion<int>();
        builder.Property(message => message.OwnerId).IsRequired().HasMaxLength(64);
        builder.Property(message => message.LogicalRoute).HasMaxLength(256);
        builder.Property(message => message.ContractId).HasMaxLength(256);
        builder.HasIndex(message => new { message.Scope, message.Key }).IsUnique();
        builder.HasIndex(message => message.State);
        builder.HasIndex(message => message.LastSeenAtUtc);
    }
}
