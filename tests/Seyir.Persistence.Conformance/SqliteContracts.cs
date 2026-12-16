using Microsoft.Extensions.Time.Testing;
using Microsoft.Data.Sqlite;
using Seyir.Core.Ports;
using Seyir.Persistence.Sqlite;

namespace Seyir.Persistence.Conformance;

/// <summary>SQLite: kurulum yok, her test sınıfı kendi bellek içi veritabanını kurar.</summary>
public sealed class SqliteCellLeaseStoreTests : CellLeaseStoreContract
{
    private SqliteDatabase? _db;

    protected override async Task<ICellLeaseStore> CreateStoreAsync()
    {
        string cs = $"Data Source=seyir-{Guid.NewGuid():N};Mode=Memory;Cache=Shared";
        _db = new SqliteDatabase(cs);

        await using (var conn = await _db.OpenAsync(Ct))
        await using (var session = new SqliteSchemaSession(conn))
        {
            var runner = new MigrationRunner(SqliteSchema.Steps, TimeProvider.System);
            await runner.MigrateAsync(session, runner.LatestVersion, contractGateOpen: true, Ct);
        }
        return new SqliteCellLeaseStore(_db);
    }

    public override async ValueTask DisposeAsync()
    {
        if (_db is not null)
        {
            await _db.DisposeAsync();
        }
        await base.DisposeAsync();
    }
}

/// <summary>Dosya tabanlı SQLite: üretimdeki WAL ve dosya kilitleri de sözleşme paketinden geçer.</summary>
public sealed class SqliteFileCellLeaseStoreTests : CellLeaseStoreContract
{
    private readonly string _path = Path.Combine(Path.GetTempPath(), $"seyir-{Guid.NewGuid():N}.db");
    private SqliteDatabase? _db;

    protected override async Task<ICellLeaseStore> CreateStoreAsync()
    {
        _db = new SqliteDatabase($"Data Source={_path}");
        await using (var conn = await _db.OpenAsync(Ct))
        await using (var session = new SqliteSchemaSession(conn))
        {
            var runner = new MigrationRunner(SqliteSchema.Steps, TimeProvider.System);
            await runner.MigrateAsync(session, runner.LatestVersion, contractGateOpen: true, Ct);
        }
        return new SqliteCellLeaseStore(_db);
    }

    public override async ValueTask DisposeAsync()
    {
        if (_db is not null)
        {
            await _db.DisposeAsync();
        }
        SqliteConnection.ClearAllPools();
        foreach (var suffix in new[] { "", "-wal", "-shm" })
        {
            File.Delete(_path + suffix);
        }
        await base.DisposeAsync();
    }
}

public sealed class SqliteMigrationTests
{
    [Fact]
    public async Task Migrating_twice_is_a_no_op()
    {
        await using var db = new SqliteDatabase($"Data Source=m-{Guid.NewGuid():N};Mode=Memory;Cache=Shared");
        var runner = new MigrationRunner(SqliteSchema.Steps, TimeProvider.System);

        for (int i = 0; i < 2; i++)
        {
            await using var conn = await db.OpenAsync(Ct);
            await using var session = new SqliteSchemaSession(conn);
            var plan = await runner.MigrateAsync(session, runner.LatestVersion, contractGateOpen: true, Ct);
            Assert.Equal(i == 0 ? SqliteSchema.Steps.Count : 0, plan.Pending.Count);
        }
    }

    [Fact]
    public void Schema_steps_are_contiguous_from_one()
    {
        var versions = SqliteSchema.Steps.Select(s => s.Version).ToArray();
        Assert.Equal(Enumerable.Range(1, versions.Length), versions);
    }
}

/// <summary>Flow, journal ve kuyruk sözleşmesi SQLite'ta (dosya tabanlı, WAL).</summary>
public sealed class SqliteStoreSetTests : StoreSetContract
{
    private readonly string _path = Path.Combine(Path.GetTempPath(), $"seyir-set-{Guid.NewGuid():N}.db");
    private SqliteDatabase? _db;

    protected override async Task<StoreSet> CreateStoresAsync()
    {
        _db = new SqliteDatabase($"Data Source={_path}");
        await using (var conn = await _db.OpenAsync(Ct))
        await using (var session = new SqliteSchemaSession(conn))
        {
            var runner = new MigrationRunner(SqliteSchema.Steps, TimeProvider.System);
            await runner.MigrateAsync(session, runner.LatestVersion, contractGateOpen: true, Ct);
        }
        return new StoreSet(new SqliteCellLeaseStore(_db), new SqliteFlowStore(_db), new SqliteJournalStore(_db), new SqliteCellQueueStore(_db));
    }

    public override async ValueTask DisposeAsync()
    {
        if (_db is not null)
        {
            await _db.DisposeAsync();
        }
        SqliteConnection.ClearAllPools();
        foreach (var suffix in new[] { "", "-wal", "-shm" })
        {
            File.Delete(_path + suffix);
        }
        await base.DisposeAsync();
    }
}

/// <summary>Lane sözleşmesi SQLite'ta (bellekte).</summary>
public sealed class SqliteLaneStoreTests : LaneStoreContract
{
    private SqliteDatabase? _db;

    protected override async Task<ILaneStore> CreateStoreAsync()
    {
        _db = new SqliteDatabase($"Data Source=lane-{Guid.NewGuid():N};Mode=Memory;Cache=Shared");
        await using (var conn = await _db.OpenAsync(Ct))
        await using (var session = new SqliteSchemaSession(conn))
        {
            var runner = new MigrationRunner(SqliteSchema.Steps, TimeProvider.System);
            await runner.MigrateAsync(session, runner.LatestVersion, contractGateOpen: true, Ct);
        }
        return new SqliteLaneStore(_db);
    }

    protected override async Task<ILaneStore?> CreateStoreWithLegacyTasksAsync(LaneKey lane, IReadOnlyList<LaneTask> tasks)
    {
        var db = new SqliteDatabase($"Data Source=lane-{Guid.NewGuid():N};Mode=Memory;Cache=Shared");
        _legacy.Add(db);
        await using var conn = await db.OpenAsync(Ct);
        await using var session = new SqliteSchemaSession(conn);
        var runner = new MigrationRunner(SqliteSchema.Steps, TimeProvider.System);
        await runner.MigrateAsync(session, 3, contractGateOpen: true, Ct); // subqueue'dan önceki şema
        foreach (var task in tasks)
        {
            await using var insert = conn.CreateCommand();
            insert.CommandText = "INSERT INTO lane_task (realm_id, lane_name, lane_kind, task_no, payload, payload_codec, payload_ver) " +
                "VALUES ($realm, $name, $kind, $task, $data, $codec, $ver);";
            insert.Parameters.AddWithValue("$realm", lane.Realm.Value.ToByteArray());
            insert.Parameters.AddWithValue("$name", lane.Name);
            insert.Parameters.AddWithValue("$kind", (int)lane.Kind);
            insert.Parameters.AddWithValue("$task", task.TaskNo);
            insert.Parameters.AddWithValue("$data", task.Payload.Data.ToArray());
            insert.Parameters.AddWithValue("$codec", (int)task.Payload.Format.Codec);
            insert.Parameters.AddWithValue("$ver", (int)task.Payload.Format.Version);
            await insert.ExecuteNonQueryAsync(Ct);
        }
        await runner.MigrateAsync(session, runner.LatestVersion, contractGateOpen: true, Ct);
        return new SqliteLaneStore(db);
    }

    private readonly List<SqliteDatabase> _legacy = [];

    public override async ValueTask DisposeAsync()
    {
        if (_db is not null)
        {
            await _db.DisposeAsync();
        }
        foreach (var db in _legacy)
        {
            await db.DisposeAsync();
        }
        await base.DisposeAsync();
    }
}

/// <summary>Üyelik sözleşmesi SQLite'ta (bellekte).</summary>
public sealed class SqliteMembershipStoreTests : MembershipStoreContract
{
    private readonly FakeTimeProvider _time = new(DateTimeOffset.UnixEpoch.AddYears(56));
    private SqliteDatabase? _db;

    protected override Task AdvanceAsync(TimeSpan by)
    {
        _time.Advance(by);
        return Task.CompletedTask;
    }

    protected override async Task<IMembershipStore> CreateStoreAsync()
    {
        _db = new SqliteDatabase($"Data Source=members-{Guid.NewGuid():N};Mode=Memory;Cache=Shared");
        await using (var conn = await _db.OpenAsync(Ct))
        await using (var session = new SqliteSchemaSession(conn))
        {
            var runner = new MigrationRunner(SqliteSchema.Steps, TimeProvider.System);
            await runner.MigrateAsync(session, runner.LatestVersion, contractGateOpen: true, Ct);
        }
        return new SqliteMembershipStore(_db, _time);
    }

    public override async ValueTask DisposeAsync()
    {
        if (_db is not null)
        {
            await _db.DisposeAsync();
        }
        await base.DisposeAsync();
    }
}

/// <summary>Küme ayarları sözleşmesi SQLite'ta (bellekte).</summary>
public sealed class SqliteClusterSettingsStoreTests : ClusterSettingsStoreContract
{
    private SqliteDatabase? _db;

    protected override async Task<IClusterSettingsStore> CreateStoreAsync()
    {
        _db = new SqliteDatabase($"Data Source=settings-{Guid.NewGuid():N};Mode=Memory;Cache=Shared");
        await using (var conn = await _db.OpenAsync(Ct))
        await using (var session = new SqliteSchemaSession(conn))
        {
            var runner = new MigrationRunner(SqliteSchema.Steps, TimeProvider.System);
            await runner.MigrateAsync(session, runner.LatestVersion, contractGateOpen: true, Ct);
        }
        return new SqliteClusterSettingsStore(_db);
    }

    public override async ValueTask DisposeAsync()
    {
        if (_db is not null)
        {
            await _db.DisposeAsync();
        }
        await base.DisposeAsync();
    }
}

/// <summary>Görünürlük deposu sözleşmesi SQLite'ta (bellekte).</summary>
public sealed class SqliteCatalogStoreTests : CatalogStoreContract
{
    private SqliteDatabase? _db;

    protected override async Task<ICatalogStore> CreateStoreAsync()
    {
        _db = new SqliteDatabase($"Data Source=catalog-{Guid.NewGuid():N};Mode=Memory;Cache=Shared");
        await using (var conn = await _db.OpenAsync(Ct))
        await using (var session = new SqliteSchemaSession(conn))
        {
            var runner = new MigrationRunner(SqliteSchema.Steps, TimeProvider.System);
            await runner.MigrateAsync(session, runner.LatestVersion, contractGateOpen: true, Ct);
        }
        return new SqliteCatalogStore(_db);
    }

    public override async ValueTask DisposeAsync()
    {
        if (_db is not null)
        {
            await _db.DisposeAsync();
        }
        await base.DisposeAsync();
    }
}

/// <summary>Nexus endpoint deposu sözleşmesi SQLite'ta (bellekte).</summary>
public sealed class SqliteNexusEndpointStoreTests : NexusEndpointStoreContract
{
    private SqliteDatabase? _db;

    protected override async Task<INexusEndpointStore> CreateStoreAsync()
    {
        _db = new SqliteDatabase($"Data Source=nexus-{Guid.NewGuid():N};Mode=Memory;Cache=Shared");
        await using (var conn = await _db.OpenAsync(Ct))
        await using (var session = new SqliteSchemaSession(conn))
        {
            var runner = new MigrationRunner(SqliteSchema.Steps, TimeProvider.System);
            await runner.MigrateAsync(session, runner.LatestVersion, contractGateOpen: true, Ct);
        }
        return new SqliteNexusEndpointStore(_db);
    }

    public override async ValueTask DisposeAsync()
    {
        if (_db is not null)
        {
            await _db.DisposeAsync();
        }
        await base.DisposeAsync();
    }
}
