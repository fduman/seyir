using Npgsql;

namespace Seyir.Persistence.Postgres;

/// <summary>PostgreSQL şema adımları (Schema/*.sql).</summary>
public static class PostgresSchema
{
    public static IReadOnlyList<ISchemaStep> Steps { get; } = EmbeddedSqlSteps.Load(typeof(PostgresSchema).Assembly);
}

/// <summary>
/// PostgreSQL migration oturumu.
/// - Kilit: oturum düzeyinde advisory lock; aynı anda tek migration çalışır, kilit oturum kapanınca bırakılır.
/// - Transaction'lı adımlar ve geçmiş kayıtları aynı transaction'da; CommitAsync çağrılmazsa geri alınır.
/// - <c>_notx</c> adımları (ör. CREATE INDEX CONCURRENTLY) açık transaction commit edildikten sonra dışarıda çalışır.
/// </summary>
public sealed class PostgresSchemaSession(NpgsqlConnection connection) : ISqlSchemaSession
{
    // Sabit, rastgele seçilmiş bir anahtar: "Seyir migration".
    private const long AdvisoryLockKey = 0x5365_7969_725F_4D47;

    private NpgsqlTransaction? _tx;
    private bool _locked;
    private bool _committed;

    public async ValueTask AcquireLockAsync(CancellationToken ct)
    {
        await using (var lockCmd = new NpgsqlCommand("SELECT pg_advisory_lock($1)", connection))
        {
            lockCmd.Parameters.Add(new NpgsqlParameter<long> { TypedValue = AdvisoryLockKey });
            await lockCmd.ExecuteNonQueryAsync(ct);
        }
        _locked = true;
        _tx = await connection.BeginTransactionAsync(ct);
        await ExecuteAsync(
            "CREATE TABLE IF NOT EXISTS schema_history (version integer PRIMARY KEY, name text NOT NULL, checksum text NOT NULL, applied_at timestamptz NOT NULL DEFAULT now(), duration_ms bigint NOT NULL)",
            ct);
    }

    public async ValueTask<IReadOnlyDictionary<int, string>> GetAppliedAsync(CancellationToken ct)
    {
        var applied = new Dictionary<int, string>();
        await using (var exists = Command("SELECT to_regclass('schema_history') IS NOT NULL"))
        {
            if (await exists.ExecuteScalarAsync(ct) is not true)
            {
                return applied;
            }
        }
        await using var select = Command("SELECT version, checksum FROM schema_history");
        await using var reader = await select.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            applied[reader.GetInt32(0)] = reader.GetString(1);
        }
        return applied;
    }

    public async ValueTask ExecuteAsync(SqlStep step, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(step);
        if (step.Transactional)
        {
            await ExecuteAsync(step.Sql, ct);
            return;
        }

        // Transaction dışında çalışması gereken adım: o ana kadarki işi commit et, adımı çalıştır, yeni transaction aç.
        if (_tx is not null)
        {
            await _tx.CommitAsync(ct);
            await _tx.DisposeAsync();
        }
        await using (var command = new NpgsqlCommand(step.Sql, connection))
        {
            await command.ExecuteNonQueryAsync(ct);
        }
        _tx = await connection.BeginTransactionAsync(ct);
    }

    public async ValueTask RecordAppliedAsync(ISchemaStep step, TimeSpan duration, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(step);
        await using var insert = Command("INSERT INTO schema_history (version, name, checksum, duration_ms) VALUES ($1, $2, $3, $4)");
        insert.Parameters.Add(new NpgsqlParameter<int> { TypedValue = step.Version });
        insert.Parameters.Add(new NpgsqlParameter<string> { TypedValue = step.Name });
        insert.Parameters.Add(new NpgsqlParameter<string> { TypedValue = step.Checksum });
        insert.Parameters.Add(new NpgsqlParameter<long> { TypedValue = (long)duration.TotalMilliseconds });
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
        if (_locked)
        {
            await using var unlock = new NpgsqlCommand("SELECT pg_advisory_unlock($1)", connection);
            unlock.Parameters.Add(new NpgsqlParameter<long> { TypedValue = AdvisoryLockKey });
            await unlock.ExecuteNonQueryAsync();
        }
    }

    private async ValueTask ExecuteAsync(string sql, CancellationToken ct)
    {
        await using var command = Command(sql);
        await command.ExecuteNonQueryAsync(ct);
    }

    private NpgsqlCommand Command(string sql) => new(sql, connection, _tx);
}
