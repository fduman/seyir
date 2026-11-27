using Microsoft.Data.Sqlite;

namespace Seyir.Persistence.Sqlite;

/// <summary>SQLite şema adımları (Schema/*.sql).</summary>
public static class SqliteSchema
{
    public static IReadOnlyList<ISchemaStep> Steps { get; } = EmbeddedSqlSteps.Load(typeof(SqliteSchema).Assembly);
}

/// <summary>
/// SQLite migration oturumu. Kilit = BEGIN IMMEDIATE ile açılan tek yazar transaction'ı.
/// CommitAsync çağrılmadan kapatılırsa her şey geri alınır; yarım migration kalıcı olmaz.
/// </summary>
public sealed class SqliteSchemaSession(SqliteConnection connection) : ISqlSchemaSession
{
    private SqliteTransaction? _tx;
    private bool _committed;

    public async ValueTask AcquireLockAsync(CancellationToken ct)
    {
        _tx = connection.BeginTransaction(deferred: false);
        await ExecuteAsync(
            "CREATE TABLE IF NOT EXISTS schema_history (version INTEGER PRIMARY KEY, name TEXT NOT NULL, checksum TEXT NOT NULL, phase INTEGER NOT NULL, applied_at TEXT NOT NULL, duration_ms INTEGER NOT NULL) STRICT;",
            ct);
    }

    public async ValueTask<IReadOnlyDictionary<int, AppliedStep>> GetAppliedAsync(CancellationToken ct)
    {
        var applied = new Dictionary<int, AppliedStep>();
        await using var exists = Command("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'schema_history';");
        if (await exists.ExecuteScalarAsync(ct) is null)
        {
            return applied;
        }
        await using var select = Command("SELECT version, checksum, phase FROM schema_history;");
        await using var reader = await select.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            applied[reader.GetInt32(0)] = new AppliedStep(reader.GetString(1), (MigrationPhase)reader.GetInt32(2));
        }
        return applied;
    }

    public async ValueTask RecordAppliedAsync(ISchemaStep step, TimeSpan duration, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(step);
        await using var insert = Command(
            "INSERT INTO schema_history (version, name, checksum, phase, applied_at, duration_ms) VALUES ($v, $n, $c, $p, datetime('now'), $d);");
        insert.Parameters.AddWithValue("$v", step.Version);
        insert.Parameters.AddWithValue("$n", step.Name);
        insert.Parameters.AddWithValue("$c", step.Checksum);
        insert.Parameters.AddWithValue("$p", (int)step.Phase);
        insert.Parameters.AddWithValue("$d", (long)duration.TotalMilliseconds);
        await insert.ExecuteNonQueryAsync(ct);
    }

    public async ValueTask CommitAsync(CancellationToken ct)
    {
        if (_tx is not null)
        {
            await _tx.CommitAsync(ct);
            _committed = true;
        }
    }

    public ValueTask ExecuteAsync(SqlStep step, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(step);
        // SQLite'ta DDL transaction içinde çalışır; _notx adımları da aynı transaction'da güvenle çalışır.
        return ExecuteAsync(step.Sql, ct);
    }

    private async ValueTask ExecuteAsync(string sql, CancellationToken ct)
    {
        await using var command = Command(sql);
        await command.ExecuteNonQueryAsync(ct);
    }

    public async ValueTask DisposeAsync()
    {
        if (_tx is not null)
        {
            if (!_committed)
            {
                await _tx.RollbackAsync();
            }
            await _tx.DisposeAsync();
        }
    }

    private SqliteCommand Command(string sql)
    {
        var command = connection.CreateCommand();
        command.Transaction = _tx;
        command.CommandText = sql;
        return command;
    }
}
