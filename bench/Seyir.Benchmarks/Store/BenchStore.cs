using Npgsql;
using Seyir.Core;
using Seyir.Core.Cells;
using Seyir.Core.Flows;
using Seyir.Core.Ports;
using Seyir.Persistence;
using Seyir.Persistence.Postgres;
using Seyir.Persistence.Sqlite;
using Seyir.Protocol.Persistence;
using Testcontainers.PostgreSql;

namespace Seyir.Benchmarks.Store;

/// <summary>
/// Store benchmark'larının veritabanı: SQLite (geçici dosya, WAL; sunucunun varsayılanı) ya da PostgreSQL
/// (Testcontainers, Docker gerekir). Her benchmark durumu boş, migration'ı uygulanmış bir veritabanıyla başlar.
/// </summary>
internal sealed class BenchStore : IAsyncDisposable
{
    public const string Sqlite = "Sqlite";
    public const string Postgres = "Postgres";

    private static readonly CellId Cell = new(1);

    private readonly Func<ValueTask> _dispose;

    private BenchStore(IFlowStore flows, IJournalStore journal, ICellQueueStore queue, CellContext cell, Func<ValueTask> dispose)
    {
        Flows = flows;
        Journal = journal;
        Queue = queue;
        CellContext = cell;
        _dispose = dispose;
    }

    public IFlowStore Flows { get; }
    public IJournalStore Journal { get; }
    public ICellQueueStore Queue { get; }
    public CellContext CellContext { get; }

    /// <summary>Önbellek sınırı küçük: biten flow'lar benchmark boyunca bellekte birikmesin.</summary>
    public FlowEngine NewEngine() => new(CellContext, Flows, Journal, new FlowEngineOptions { MaxCachedFlows = 1_000 });

    public static async Task<BenchStore> CreateAsync(string kind, CancellationToken ct) => kind switch
    {
        Sqlite => await CreateSqliteAsync(ct),
        Postgres => await CreatePostgresAsync(ct),
        _ => throw new ArgumentOutOfRangeException(nameof(kind), kind, null),
    };

    private static async Task<BenchStore> CreateSqliteAsync(CancellationToken ct)
    {
        string path = Path.Combine(Path.GetTempPath(), $"seyir-bench-{Guid.NewGuid():N}.db");
        var db = new SqliteDatabase($"Data Source={path}");
        await using (var conn = await db.OpenAsync(ct))
        await using (var session = new SqliteSchemaSession(conn))
        {
            var runner = new MigrationRunner(SqliteSchema.Steps, TimeProvider.System);
            await runner.MigrateAsync(session, runner.LatestVersion, contractGateOpen: true, ct);
        }
        var cell = await AcquireAsync(new SqliteCellLeaseStore(db), ct);
        return new BenchStore(new SqliteFlowStore(db), new SqliteJournalStore(db), new SqliteCellQueueStore(db), cell, async () =>
        {
            await cell.DisposeAsync();
            await db.DisposeAsync();
            Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools();
            foreach (var suffix in new[] { "", "-wal", "-shm" })
            {
                File.Delete(path + suffix);
            }
        });
    }

    private static async Task<BenchStore> CreatePostgresAsync(CancellationToken ct)
    {
        var container = new PostgreSqlBuilder("postgres:17-alpine").Build();
        await container.StartAsync(ct);
        var db = NpgsqlDataSource.Create(container.GetConnectionString());
        await using (var conn = await db.OpenConnectionAsync(ct))
        await using (var session = new PostgresSchemaSession(conn))
        {
            var runner = new MigrationRunner(PostgresSchema.Steps, TimeProvider.System);
            await runner.MigrateAsync(session, runner.LatestVersion, contractGateOpen: true, ct);
        }
        var cell = await AcquireAsync(new PostgresCellLeaseStore(db), ct);
        return new BenchStore(new PostgresFlowStore(db), new PostgresJournalStore(db), new PostgresCellQueueStore(db), cell, async () =>
        {
            await cell.DisposeAsync();
            await db.DisposeAsync();
            await container.DisposeAsync();
        });
    }

    private static async Task<CellContext> AcquireAsync(ICellLeaseStore leases, CancellationToken ct) =>
        await CellContext.AcquireAsync(Cell, leases, () => FlowCodec.Encode(new CellState()), null, ct)
        ?? throw new InvalidOperationException("cell could not be acquired");

    public ValueTask DisposeAsync() => _dispose();
}
