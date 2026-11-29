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

    public override async ValueTask DisposeAsync()
    {
        if (_db is not null)
        {
            await _db.DisposeAsync();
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

    [Fact]
    public async Task Phase_one_database_keeps_a_single_cell()
    {
        // Faz 1 veritabanı: sürüm 3'e kadar migrate edilmiş, cell 1 kullanılmış. Sürüm 4 cell sayısını 1'e sabitler.
        await using var db = new SqliteDatabase($"Data Source=phase1-{Guid.NewGuid():N};Mode=Memory;Cache=Shared");
        await using var conn = await db.OpenAsync(Ct);
        var runner = new MigrationRunner(SqliteSchema.Steps, TimeProvider.System);
        await using (var session = new SqliteSchemaSession(conn))
        {
            await runner.MigrateAsync(session, 3, contractGateOpen: true, Ct);
        }
        await using (var insert = conn.CreateCommand())
        {
            insert.CommandText = "INSERT INTO cell_lease (cell_no, epoch, owner_token, state_blob, state_codec, state_ver) VALUES (1, 1, x'00', x'00', 1, 1);";
            await insert.ExecuteNonQueryAsync(Ct);
        }
        await using (var session = new SqliteSchemaSession(conn))
        {
            await runner.MigrateAsync(session, runner.LatestVersion, contractGateOpen: true, Ct);
        }

        Assert.Equal("1", await new SqliteClusterSettingsStore(db).GetOrInitAsync("cell_count", "16", Ct));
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
