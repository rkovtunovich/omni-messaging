using Infrastructure.Messaging.Idempotency;
using Infrastructure.Messaging.Outbox;
using Microsoft.EntityFrameworkCore;

internal sealed class CleanRoomDbContext(DbContextOptions<CleanRoomDbContext> options)
    : DbContext(options), IOutboxDbContext, IConsumerIdempotencyDbContext
{
    public DbSet<OutboxMessage> OutboxMessages => Set<OutboxMessage>();

    public DbSet<ProcessedMessageEntity> ProcessedMessages => Set<ProcessedMessageEntity>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.ConfigureOutbox();
        modelBuilder.ConfigureConsumerIdempotency();
    }
}
