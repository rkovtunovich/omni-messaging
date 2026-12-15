using System.Data.Common;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.EntityFrameworkCore.Storage;

namespace Infrastructure.Messaging.Outbox;

internal sealed class OutboxOrderingSaveChangesInterceptor : SaveChangesInterceptor, IDbTransactionInterceptor
{
    private const string NpgsqlProviderName = "Npgsql.EntityFrameworkCore.PostgreSQL";
    private const string SqliteProviderName = "Microsoft.EntityFrameworkCore.Sqlite";
    private const string InMemoryProviderName = "Microsoft.EntityFrameworkCore.InMemory";
    private const string AcquireLockSql = "SELECT pg_advisory_xact_lock(hashtextextended(@stream_key, 0));";

    public override InterceptionResult<int> SavingChanges(
        DbContextEventData eventData,
        InterceptionResult<int> result)
    {
        PrepareSave(eventData.Context);
        return result;
    }

    public override async ValueTask<InterceptionResult<int>> SavingChangesAsync(
        DbContextEventData eventData,
        InterceptionResult<int> result,
        CancellationToken cancellationToken = default)
    {
        await PrepareSaveAsync(eventData.Context, cancellationToken);
        return result;
    }

    public DbTransaction TransactionStarted(
        DbConnection connection,
        TransactionEndEventData eventData,
        DbTransaction result)
    {
        if (eventData.Context is { } context)
            AcquireStreamLocks(context, result);

        return result;
    }

    public async ValueTask<DbTransaction> TransactionStartedAsync(
        DbConnection connection,
        TransactionEndEventData eventData,
        DbTransaction result,
        CancellationToken cancellationToken = default)
    {
        if (eventData.Context is { } context)
            await AcquireStreamLocksAsync(context, result, cancellationToken);

        return result;
    }

    private static void PrepareSave(DbContext? context)
    {
        if (context is null || GetStreamKeys(context) is [])
            return;

        EnsureSupportedProvider(context);

        if (context.Database.CurrentTransaction is { } transaction)
        {
            AcquireStreamLocks(context, transaction.GetDbTransaction());
            return;
        }

        context.Database.AutoTransactionBehavior = AutoTransactionBehavior.Always;
    }

    private static async Task PrepareSaveAsync(DbContext? context, CancellationToken cancellationToken)
    {
        if (context is null || GetStreamKeys(context) is [])
            return;

        EnsureSupportedProvider(context);

        if (context.Database.CurrentTransaction is { } transaction)
        {
            await AcquireStreamLocksAsync(context, transaction.GetDbTransaction(), cancellationToken);
            return;
        }

        context.Database.AutoTransactionBehavior = AutoTransactionBehavior.Always;
    }

    private static void AcquireStreamLocks(DbContext context, DbTransaction transaction)
    {
        var streamKeys = GetStreamKeys(context);
        if (streamKeys is [] || !RequiresAdvisoryLocks(context))
            return;

        using var command = CreateLockCommand(transaction);
        var streamKeyParameter = command.Parameters[0];

        foreach (var streamKey in streamKeys)
        {
            streamKeyParameter.Value = streamKey;
            command.ExecuteNonQuery();
        }
    }

    private static async Task AcquireStreamLocksAsync(
        DbContext context,
        DbTransaction transaction,
        CancellationToken cancellationToken)
    {
        var streamKeys = GetStreamKeys(context);
        if (streamKeys is [] || !RequiresAdvisoryLocks(context))
            return;

        await using var command = CreateLockCommand(transaction);
        var streamKeyParameter = command.Parameters[0];

        foreach (var streamKey in streamKeys)
        {
            streamKeyParameter.Value = streamKey;
            await command.ExecuteNonQueryAsync(cancellationToken);
        }
    }

    private static DbCommand CreateLockCommand(DbTransaction transaction)
    {
        var connection = transaction.Connection
            ?? throw new InvalidOperationException("The outbox ordering transaction has no active database connection.");
        var command = connection.CreateCommand();
        command.Transaction = transaction;
        command.CommandText = AcquireLockSql;

        var parameter = command.CreateParameter();
        parameter.ParameterName = "stream_key";
        command.Parameters.Add(parameter);

        return command;
    }

    private static string[] GetStreamKeys(DbContext context)
    {
        return [.. context.ChangeTracker
            .Entries<OutboxMessage>()
            .Where(entry => entry.State is EntityState.Added && entry.Entity.OrderingKey is not null)
            .Select(entry => CreateStreamLockKey(entry.Entity))
            .Distinct(StringComparer.Ordinal)
            .Order(StringComparer.Ordinal)];
    }

    private static string CreateStreamLockKey(OutboxMessage message)
    {
        var orderingKey = message.OrderingKey
            ?? throw new InvalidOperationException("A keyed outbox stream cannot have a null ordering key.");

        return $"{message.LogicalRoute.Length}:{message.LogicalRoute}{orderingKey}";
    }

    private static void EnsureSupportedProvider(DbContext context)
    {
        var providerName = context.Database.ProviderName;
        if (providerName is NpgsqlProviderName or SqliteProviderName or InMemoryProviderName)
            return;

        throw new InvalidOperationException(
            $"Keyed outbox ordering is not supported by Entity Framework provider '{providerName ?? "unknown"}'.");
    }

    private static bool RequiresAdvisoryLocks(DbContext context) =>
        context.Database.ProviderName is NpgsqlProviderName;
}
