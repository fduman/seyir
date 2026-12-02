using Npgsql;

namespace Seyir.Persistence.Postgres;

/// <summary>PostgreSQL şema adımları (Schema/*.sql).</summary>
public static class PostgresSchema
{
    public static IReadOnlyList<ISchemaStep> Steps { get; } = EmbeddedSqlSteps.Load(typeof(PostgresSchema).Assembly);
}

/// <summary>
/// PostgreSQL migration oturumu.
/// - Kilit: oturum düzeyinde advisory lock (<c>pg_try_advisory_lock</c>, süre sınırlı yeniden deneme);
///   aynı anda tek migration çalışır; DisposeAsync kilidi koşulsuz bırakır (bağlantı havuza
///   sıfırlanmadan döner).
/// - Transaction'lı adımlar ve geçmiş kayıtları aynı transaction'da; CommitAsync çağrılmazsa geri alınır.
/// - <c>_notx</c> adımları (ör. CREATE INDEX CONCURRENTLY) açık transaction commit edildikten sonra dışarıda,
///   tek ifade olarak çalışır (Npgsql çok ifadeli metni örtük bir transaction içinde gönderir).
/// </summary>
public sealed class PostgresSchemaSession(NpgsqlConnection connection, TimeSpan? lockTimeout = null) : ISqlSchemaSession
{
    // Sabit anahtar: "Seyir_MG".
    private const long AdvisoryLockKey = 0x5365_7969_725F_4D47;

    private readonly TimeSpan _lockTimeout = lockTimeout ?? TimeSpan.FromMinutes(5);
    private NpgsqlTransaction? _tx;

    public async ValueTask AcquireLockAsync(CancellationToken ct)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
        timeout.CancelAfter(_lockTimeout);
        try
        {
            while (!await TryLockAsync(timeout.Token))
            {
                await Task.Delay(TimeSpan.FromSeconds(1), timeout.Token);
            }
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            throw new TimeoutException($"Another migration holds the schema lock; gave up after {_lockTimeout}.");
        }
        _tx = await connection.BeginTransactionAsync(ct);
        await ExecuteAsync(
            "CREATE TABLE IF NOT EXISTS schema_history (version integer PRIMARY KEY, name text NOT NULL, checksum text NOT NULL, " +
            "phase smallint NOT NULL, applied_at timestamptz NOT NULL DEFAULT now(), duration_ms bigint NOT NULL)",
            ct);
    }

    public async ValueTask<IReadOnlyDictionary<int, AppliedStep>> GetAppliedAsync(CancellationToken ct)
    {
        var applied = new Dictionary<int, AppliedStep>();
        await using (var exists = Command("SELECT to_regclass('schema_history') IS NOT NULL"))
        {
            if (await exists.ExecuteScalarAsync(ct) is not true)
            {
                return applied;
            }
        }
        await using var select = Command("SELECT version, checksum, phase FROM schema_history");
        await using var reader = await select.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            applied[reader.GetInt32(0)] = new AppliedStep(reader.GetString(1), (MigrationPhase)reader.GetInt16(2));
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
        await CommitCurrentAsync(ct);
        await using (var command = new NpgsqlCommand(step.Sql, connection))
        {
            await command.ExecuteNonQueryAsync(ct);
        }
        _tx = await connection.BeginTransactionAsync(ct);
    }

    public async ValueTask RecordAppliedAsync(ISchemaStep step, TimeSpan duration, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(step);
        await using var insert = Command("INSERT INTO schema_history (version, name, checksum, phase, duration_ms) VALUES ($1, $2, $3, $4, $5)");
        insert.Parameters.Add(new NpgsqlParameter<int> { TypedValue = step.Version });
        insert.Parameters.Add(new NpgsqlParameter<string> { TypedValue = step.Name });
        insert.Parameters.Add(new NpgsqlParameter<string> { TypedValue = step.Checksum });
        insert.Parameters.Add(new NpgsqlParameter<short> { TypedValue = (short)step.Phase });
        insert.Parameters.Add(new NpgsqlParameter<long> { TypedValue = (long)duration.TotalMilliseconds });
        await insert.ExecuteNonQueryAsync(ct);
    }

    public ValueTask CommitAsync(CancellationToken ct) => CommitCurrentAsync(ct);

    public async ValueTask DisposeAsync()
    {
        try
        {
            if (_tx is not null)
            {
                await _tx.RollbackAsync(); // commit edilmemiş iş geri alınır
                await _tx.DisposeAsync();
                _tx = null;
            }
        }
        finally
        {
            // Koşulsuz: kilit sunucuda alınıp yanıt iptalle kesilmiş olabilir; kilit oturumda yaşar. Bağlantı
            // havuza döner ve havuz dönüşte oturumu sıfırlamaz (No Reset On Close), o yüzden kilit burada bırakılmalı.
            // Oturumdaki tek advisory lock bu; bağlantı kopuksa sunucu kilidi oturumla birlikte zaten bırakır.
            if (connection.State == System.Data.ConnectionState.Open)
            {
                await using var unlock = new NpgsqlCommand("SELECT pg_advisory_unlock_all()", connection);
                await unlock.ExecuteNonQueryAsync();
            }
        }
    }

    private async ValueTask<bool> TryLockAsync(CancellationToken ct)
    {
        await using var lockCmd = new NpgsqlCommand("SELECT pg_try_advisory_lock($1)", connection);
        lockCmd.Parameters.Add(new NpgsqlParameter<long> { TypedValue = AdvisoryLockKey });
        return await lockCmd.ExecuteScalarAsync(ct) is true;
    }

    private async ValueTask CommitCurrentAsync(CancellationToken ct)
    {
        if (_tx is not null)
        {
            await _tx.CommitAsync(ct);
            await _tx.DisposeAsync();
            _tx = null;
        }
    }

    private async ValueTask ExecuteAsync(string sql, CancellationToken ct)
    {
        await using var command = Command(sql);
        await command.ExecuteNonQueryAsync(ct);
    }

    private NpgsqlCommand Command(string sql) => new(sql, connection, _tx);
}
