using Core.Abstraction.Services;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore.Diagnostics;

namespace Infrastructure.Messaging.Idempotency.Sqlite.IntegrationTests;

internal sealed class SqliteLedger : IDisposable
{
    private readonly string path = Path.Combine(AppContext.BaseDirectory, $"ledger-{Guid.NewGuid():N}.db");

    public DateTimeOffset Now { get; set; } = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);

    public LedgerContext Open(params IInterceptor[] interceptors)
    {
        var connection = new SqliteConnectionStringBuilder { DataSource = path, Pooling = false };
        var options = new DbContextOptionsBuilder<LedgerContext>()
            .UseSqlite(connection.ToString())
            .AddInterceptors(interceptors)
            .Options;

        return new LedgerContext(options, new Clock(this));
    }

    public async Task InitializeAsync()
    {
        await using var context = Open();
        await context.Database.EnsureCreatedAsync();
    }

    public void Dispose() => File.Delete(path);

    private sealed class Clock(SqliteLedger ledger) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => ledger.Now;
    }
}

internal sealed class LedgerContext(DbContextOptions<LedgerContext> options, TimeProvider clock)
    : DbContext(options), IConsumerIdempotencyDbContext
{
    public DbSet<ProcessedMessageEntity> ProcessedMessages => Set<ProcessedMessageEntity>();

    public IConsumerIdempotencyStore Claims => new EfCoreConsumerIdempotencyStore<LedgerContext>(this, clock, new Ids());

    public IConsumerRetryAttemptStore Retries => new EfCoreConsumerRetryAttemptStore<LedgerContext>(this, clock, new Ids());

    protected override void OnModelCreating(ModelBuilder modelBuilder) => modelBuilder.ConfigureConsumerIdempotency();

    private sealed class Ids : IGuidGenerator
    {
        public Guid Create() => Guid.NewGuid();
    }
}
