using System.Reflection;
using System.Security.Cryptography;
using System.Text;
using Microsoft.Data.Sqlite;

namespace Seyir.Persistence.Sqlite;

/// <summary>Gömülü .sql dosyalarından (Schema/NNNN_ad.sql) migration adımları üretir.</summary>
public static class SqliteSchema
{
    public static IReadOnlyList<ISchemaStep> Steps { get; } = LoadSteps();

    private static ISchemaStep[] LoadSteps()
    {
        var assembly = typeof(SqliteSchema).Assembly;
        return assembly.GetManifestResourceNames()
            .Where(n => n.EndsWith(".sql", StringComparison.Ordinal))
            .Select(n => (ISchemaStep)new SqlFileStep(assembly, n))
            .OrderBy(s => s.Version)
            .ToArray();
    }

    private sealed class SqlFileStep : ISchemaStep
    {
        private readonly string _sql;

        public SqlFileStep(Assembly assembly, string resource)
        {
            // Kaynak adı: Seyir.Persistence.Sqlite.Schema.0001_cells_and_queues.sql
            string file = resource[(resource.IndexOf(".Schema.", StringComparison.Ordinal) + ".Schema.".Length)..];
            Version = int.Parse(file.AsSpan(0, 4), System.Globalization.CultureInfo.InvariantCulture);
            Name = file[5..^4];

            using var stream = assembly.GetManifestResourceStream(resource)
                ?? throw new InvalidOperationException($"Missing schema resource {resource}.");
            using var reader = new StreamReader(stream);
            _sql = reader.ReadToEnd();
            Checksum = Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(_sql)));
        }

        public int Version { get; }
        public string Name { get; }
        public string Checksum { get; }
        public bool Transactional => true; // SQLite'ta DDL transaction içinde çalışır.
        public MigrationPhase Phase => Name.StartsWith("contract_", StringComparison.Ordinal) ? MigrationPhase.Contract : MigrationPhase.Expand;

        public ValueTask ApplyAsync(ISchemaSession session, CancellationToken ct) =>
            ((SqliteSchemaSession)session).ExecuteAsync(_sql, ct);
    }
}

/// <summary>
/// SQLite migration oturumu. Kilit = BEGIN IMMEDIATE ile açılan tek yazar transaction'ı.
/// CommitAsync çağrılmadan kapatılırsa her şey geri alınır; yarım migration kalıcı olmaz.
/// </summary>
public sealed class SqliteSchemaSession(SqliteConnection connection) : ISchemaSession
{
    private SqliteTransaction? _tx;
    private bool _committed;

    public async ValueTask AcquireLockAsync(CancellationToken ct)
    {
        _tx = connection.BeginTransaction(deferred: false);
        await ExecuteAsync(
            "CREATE TABLE IF NOT EXISTS schema_history (version INTEGER PRIMARY KEY, name TEXT NOT NULL, checksum TEXT NOT NULL, applied_at TEXT NOT NULL, duration_ms INTEGER NOT NULL) STRICT;",
            ct);
    }

    public async ValueTask<IReadOnlyDictionary<int, string>> GetAppliedAsync(CancellationToken ct)
    {
        var applied = new Dictionary<int, string>();
        await using var exists = Command("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'schema_history';");
        if (await exists.ExecuteScalarAsync(ct) is null)
        {
            return applied;
        }
        await using var select = Command("SELECT version, checksum FROM schema_history;");
        await using var reader = await select.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            applied[reader.GetInt32(0)] = reader.GetString(1);
        }
        return applied;
    }

    public async ValueTask RecordAppliedAsync(ISchemaStep step, TimeSpan duration, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(step);
        await using var insert = Command(
            "INSERT INTO schema_history (version, name, checksum, applied_at, duration_ms) VALUES ($v, $n, $c, datetime('now'), $d);");
        insert.Parameters.AddWithValue("$v", step.Version);
        insert.Parameters.AddWithValue("$n", step.Name);
        insert.Parameters.AddWithValue("$c", step.Checksum);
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

    internal async ValueTask ExecuteAsync(string sql, CancellationToken ct)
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
