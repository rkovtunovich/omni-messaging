using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata.Builders;

namespace Infrastructure.Messaging.Outbox;

/// <summary>
/// Entity Framework model builder extensions for configuring the outbox schema.
/// </summary>
public static class OutboxModelBuilderExtensions
{
    /// <summary>
    /// Configures the outbox message entity using a <see cref="ModelBuilder"/>.
    /// </summary>
    /// <param name="modelBuilder">The model builder to configure.</param>
    public static void ConfigureOutbox(this ModelBuilder modelBuilder)
    {
        ArgumentNullException.ThrowIfNull(modelBuilder);

        ConfigureOutbox(modelBuilder.Entity<OutboxMessage>());
    }

    /// <summary>
    /// Configures the outbox message entity using an entity type builder.
    /// </summary>
    /// <param name="builder">The entity type builder to configure.</param>
    public static void ConfigureOutbox(this EntityTypeBuilder<OutboxMessage> builder)
    {
        ArgumentNullException.ThrowIfNull(builder);

        builder.HasKey(message => message.OutboxId);
        builder.Property(message => message.EventId).IsRequired();
        builder.Property(message => message.EnqueueSequence).ValueGeneratedOnAdd();
        builder.Property(message => message.LogicalRoute).IsRequired().HasMaxLength(256);
        builder.Property(message => message.TransportName).IsRequired().HasMaxLength(64);
        builder.Property(message => message.BindingVersion).IsRequired().HasMaxLength(64);
        builder.Property(message => message.Destination).IsRequired().HasMaxLength(512);
        builder.Property(message => message.OrderingKey).HasMaxLength(512);
        builder.Property(message => message.ContractId).IsRequired().HasMaxLength(256);
        builder.Property(message => message.ContentType).IsRequired().HasMaxLength(128);
        builder.Property(message => message.Headers).IsRequired();
        builder.Property(message => message.Payload).IsRequired();
        builder.Property(message => message.State).HasConversion<int>();
        builder.Property(message => message.StateUpdatedAtUtc).IsRequired();
        builder.Property(message => message.LeaseId).IsConcurrencyToken();
        builder.HasIndex(
            message => new
            {
                message.State,
                message.OccurredAtUtc
            });
        builder.HasIndex(
            message => new
            {
                message.State,
                message.NextAttemptAtUtc,
                message.OccurredAtUtc
            });
        builder.HasIndex(
            message => new
            {
                message.State,
                message.StateUpdatedAtUtc
            });
        builder.HasIndex(
            message => new
            {
                message.LogicalRoute,
                message.OrderingKey,
                message.State,
                message.EnqueueSequence
            });
        builder.HasIndex(
            message => new
            {
                message.State,
                message.TransportName,
                message.BindingVersion,
                message.Destination
            });
    }
}
