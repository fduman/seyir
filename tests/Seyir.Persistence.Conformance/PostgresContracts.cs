using Npgsql;
using Seyir.Core;
using Seyir.Core.Ports;
using Seyir.Persistence.Postgres;
using Testcontainers.PostgreSql;

namespace Seyir.Persistence.Conformance;

/// <summary>
/// Testlerin tamamı için tek bir PostgreSQL konteyneri; her test kendi veritabanını açar.
/// Docker yoksa testler atlanmaz, başarısız olur: CI'da PostgreSQL her PR'da koşar.
/// </summary>
public sealed class PostgresFixture : IAsyncLifetime
{
    private readonly PostgreSqlContainer _container = new PostgreSqlBuilder("postgres:17-alpine").Build();

    public async ValueTask InitializeAsync() => await _container.StartAsync();

    public async ValueTask DisposeAsync() => await _container.DisposeAsync();

    /// <summary>Boş bir veritabanı oluşturur, migration'ları uygular ve veri kaynağını döndürür.</summary>
    public async Task<NpgsqlDataSource> CreateMigratedDatabaseAsync(int? commandTimeoutSeconds = null, int? version = null)
    {
        string name = $"seyir_{Guid.NewGuid():N}";
        await using (var admin = NpgsqlDataSource.Create(_container.GetConnectionString()))
        await using (var create = admin.CreateCommand($"CREATE DATABASE {name}"))
        {
            await create.ExecuteNonQueryAsync(Ct);
        }

        var builder = new NpgsqlConnectionStringBuilder(_container.GetConnectionString()) { Database = name };
        if (commandTimeoutSeconds is { } timeout)
        {
            builder.CommandTimeout = timeout;
        }
        var db = NpgsqlDataSource.Create(builder.ConnectionString);
        await using var conn = await db.OpenConnectionAsync(Ct);
        await using var session = new PostgresSchemaSession(conn);
        var runner = new MigrationRunner(PostgresSchema.Steps, TimeProvider.System);
        await runner.MigrateAsync(session, version ?? runner.LatestVersion, contractGateOpen: true, Ct);
        return db;
    }
}

[CollectionDefinition(Name)]
public sealed class PostgresCollection : ICollectionFixture<PostgresFixture>
{
    public const string Name = "postgres";
}

[Collection(PostgresCollection.Name)]
public sealed class PostgresCellLeaseStoreTests(PostgresFixture fixture) : CellLeaseStoreContract
{
    private NpgsqlDataSource? _db;

    protected override async Task<ICellLeaseStore> CreateStoreAsync()
    {
        _db = await fixture.CreateMigratedDatabaseAsync();
        return new PostgresCellLeaseStore(_db);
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

[Collection(PostgresCollection.Name)]
public sealed class PostgresMigrationTests(PostgresFixture fixture)
{
    [Fact]
    public async Task Migrating_twice_is_a_no_op()
    {
        await using var db = await fixture.CreateMigratedDatabaseAsync();
        await using var conn = await db.OpenConnectionAsync(Ct);
        await using var session = new PostgresSchemaSession(conn);
        var runner = new MigrationRunner(PostgresSchema.Steps, TimeProvider.System);
        var plan = await runner.MigrateAsync(session, runner.LatestVersion, contractGateOpen: true, Ct);
        Assert.Empty(plan.Pending);
        Assert.Equal(runner.LatestVersion, plan.CurrentVersion);
    }

    [Fact]
    public async Task Notx_step_runs_outside_the_transaction_and_is_recorded()
    {
        await using var db = await fixture.CreateMigratedDatabaseAsync();
        var steps = PostgresSchema.Steps
            .Append(SqlStep.Create(PostgresSchema.Steps.Count + 1, "journal_by_version_notx",
                "CREATE INDEX CONCURRENTLY IF NOT EXISTS journal_node_by_version ON journal_node (event_version);"))
            .ToArray();

        await using (var conn = await db.OpenConnectionAsync(Ct))
        await using (var session = new PostgresSchemaSession(conn))
        {
            var plan = await new MigrationRunner(steps, TimeProvider.System).MigrateAsync(session, steps.Length, true, Ct);
            Assert.Single(plan.Pending);
        }

        await using var check = db.CreateCommand("SELECT count(*) FROM pg_indexes WHERE indexname = 'journal_node_by_version'");
        Assert.Equal(1L, await check.ExecuteScalarAsync(Ct));
    }

    [Fact]
    public async Task Failed_step_rolls_back_and_releases_the_lock()
    {
        await using var db = await fixture.CreateMigratedDatabaseAsync();
        var steps = PostgresSchema.Steps
            .Append(SqlStep.Create(PostgresSchema.Steps.Count + 1, "broken", "CREATE TABLE t_ok (x int); SELECT * FROM no_such_table;"))
            .ToArray();

        await using var conn = await db.OpenConnectionAsync(Ct);
        await using (var session = new PostgresSchemaSession(conn))
        {
            await Assert.ThrowsAsync<PostgresException>(
                () => new MigrationRunner(steps, TimeProvider.System).MigrateAsync(session, steps.Length, true, Ct).AsTask());
        }

        // Bağlantı hâlâ açık (havuz sıfırlaması kilidi bırakmış olamaz); kilidi oturumun kendisi bırakmış olmalı.
        await using (var locks = db.CreateCommand("SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND database = (SELECT oid FROM pg_database WHERE datname = current_database())"))
        {
            Assert.Equal(0L, await locks.ExecuteScalarAsync(Ct));
        }
        await using var exists = db.CreateCommand("SELECT to_regclass('t_ok') IS NULL");
        Assert.Equal(true, await exists.ExecuteScalarAsync(Ct));       // yarım adım geri alındı
    }
}

[Collection(PostgresCollection.Name)]
public sealed class PostgresCommitOutcomeTests(PostgresFixture fixture)
{
    [Fact]
    public async Task Real_timeout_during_lease_write_is_reported_as_unknown_not_lost()
    {
        // Satırı başka bir transaction'da kilitle; kira yazısı komut zaman aşımına uğrasın.
        await using var db = await fixture.CreateMigratedDatabaseAsync(commandTimeoutSeconds: 1);
        var store = new PostgresCellLeaseStore(db);
        var empty = new Blob(ReadOnlyMemory<byte>.Empty, new BlobFormat(BlobFormat.Protobuf, 1));
        await store.GetOrCreateAsync(new CellId(1), () => empty, Ct);

        await using var holder = await db.OpenConnectionAsync(Ct);
        await using var tx = await holder.BeginTransactionAsync(Ct);
        await using (var lockRow = new NpgsqlCommand("SELECT 1 FROM cell_lease WHERE cell_no = 1 FOR UPDATE", holder, tx))
        {
            await lockRow.ExecuteNonQueryAsync(Ct);
        }

        await Assert.ThrowsAsync<CommitOutcomeUnknownException>(
            () => store.UpdateAsync(new CellId(1), new Epoch(0), new Epoch(1), Guid.NewGuid(), empty, Ct).AsTask());
        await tx.RollbackAsync(Ct);
    }
}

/// <summary>
/// Arka plan defter tutma yazılarının eşzamansız commit'i (<see cref="PostgresAsyncCommit"/>): ayar yalnızca o
/// transaction'ın commit'ine uygulanır ve havuza dönen bağlantıda kalmaz (flow yazıları dayanıklı kalmalı).
/// </summary>
[Collection(PostgresCollection.Name)]
public sealed class PostgresAsyncCommitTests(PostgresFixture fixture)
{
    [Fact]
    public async Task Async_commit_applies_to_the_implicit_batch_transaction_only()
    {
        await using var db = await fixture.CreateMigratedDatabaseAsync();
        await using var conn = await OpenDurableAsync(db);
        await using (var batch = new NpgsqlBatch(conn))
        {
            PostgresAsyncCommit.Add(batch);
            batch.BatchCommands.Add(new NpgsqlBatchCommand("SELECT current_setting('synchronous_commit')"));
            await using var r = await batch.ExecuteReaderAsync(Ct);
            await r.NextResultAsync(Ct);
            Assert.True(await r.ReadAsync(Ct));
            Assert.Equal("off", r.GetString(0)); // commit bu ayarla yapılır
        }
        await using var after = new NpgsqlCommand("SHOW synchronous_commit", conn);
        Assert.Equal("on", (string?)await after.ExecuteScalarAsync(Ct)); // sonraki transaction (flow yazısı) dayanıklı
    }

    [Fact]
    public async Task Async_commit_applies_to_the_explicit_transaction_only()
    {
        await using var db = await fixture.CreateMigratedDatabaseAsync();
        await using var conn = await OpenDurableAsync(db);
        await using (var tx = await conn.BeginTransactionAsync(Ct))
        {
            await using var batch = new NpgsqlBatch(conn, tx);
            PostgresAsyncCommit.Add(batch);
            batch.BatchCommands.Add(new NpgsqlBatchCommand("SELECT current_setting('synchronous_commit')"));
            await using (var r = await batch.ExecuteReaderAsync(Ct))
            {
                await r.NextResultAsync(Ct);
                Assert.True(await r.ReadAsync(Ct));
                Assert.Equal("off", r.GetString(0));
            }
            await tx.CommitAsync(Ct);
        }
        await using var after = new NpgsqlCommand("SHOW synchronous_commit", conn);
        Assert.Equal("on", (string?)await after.ExecuteScalarAsync(Ct));
    }

    /// <summary>Test konteyneri hız için synchronous_commit=off ile çalışır; oturumda üretimdeki varsayılan (on) kurulur.</summary>
    private static async Task<NpgsqlConnection> OpenDurableAsync(NpgsqlDataSource db)
    {
        var conn = await db.OpenConnectionAsync(Ct);
        await using var set = new NpgsqlCommand("SET synchronous_commit = on", conn);
        await set.ExecuteNonQueryAsync(Ct);
        return conn;
    }
}

public sealed class PostgresErrorMappingTests
{
    [Fact]
    public void Server_rejection_is_not_ambiguous() =>
        Assert.False(PostgresErrors.IsOutcomeUnknown(new PostgresException("boom", "ERROR", "ERROR", "23505")));

    [Fact]
    public void Timeout_and_cancellation_are_ambiguous()
    {
        Assert.True(PostgresErrors.IsOutcomeUnknown(new NpgsqlException("timeout", new TimeoutException())));
        Assert.True(PostgresErrors.IsOutcomeUnknown(new NpgsqlException("io", new IOException())));
        Assert.True(PostgresErrors.IsOutcomeUnknown(new OperationCanceledException()));
    }
}

/// <summary>Flow, journal ve kuyruk sözleşmesi PostgreSQL'de.</summary>
[Collection(PostgresCollection.Name)]
public sealed class PostgresStoreSetTests(PostgresFixture fixture) : StoreSetContract
{
    private NpgsqlDataSource? _db;

    protected override async Task<StoreSet> CreateStoresAsync()
    {
        _db = await fixture.CreateMigratedDatabaseAsync();
        return new StoreSet(new PostgresCellLeaseStore(_db), new PostgresFlowStore(_db), new PostgresJournalStore(_db), new PostgresCellQueueStore(_db));
    }

    [Fact]
    public async Task A_running_write_still_corrects_a_current_row_that_differs()
    {
        // Süren run'ın yazısı current'a dokunmaz; satır beklenenden farklıysa aynı transaction'da düzeltilir.
        var one = new Blob(new byte[] { 1 }, new BlobFormat(BlobFormat.Protobuf, 1));
        var flow = new FlowRef(Realm, "summary", Guid.NewGuid());
        var snapshot = new FlowSnapshot(flow, "req", FlowRunStatus.Running, 1, DateTimeOffset.UnixEpoch, 1, 3, 0, one,
            new Dictionary<long, Blob>(), new Dictionary<string, Blob>(), new Dictionary<long, Blob>(), []);
        Assert.Equal(FlowWriteOutcome.Committed, (await Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.BrandNew, snapshot), Ct)).Outcome);
        var mutation = new FlowMutation(flow, 1, FlowRunStatus.Running, 1, 10, 7, one, new Dictionary<long, Blob>(), [],
            new Dictionary<string, Blob>(), [], new Dictionary<long, Blob>(), [], null, false, []);
        Assert.Equal(FlowWriteOutcome.Committed, await Stores.Flows.UpdateAsync(new(Cell, Epoch, FlowUpdateMode.UpdateCurrent, mutation), Ct));
        Assert.Equal(7, (await Stores.Flows.GetCurrentAsync(Cell, Realm, "summary", Ct))!.LastWriteVersion);
        Assert.Equal(FlowWriteOutcome.Committed, await Stores.Flows.UpdateAsync(new(Cell, Epoch, FlowUpdateMode.UpdateCurrent,
            mutation with { ExpectedStateVersion = 2, Status = FlowRunStatus.Closed, ExecutionStatus = 2 }), Ct));
        Assert.Equal(FlowRunStatus.Closed, (await Stores.Flows.GetCurrentAsync(Cell, Realm, "summary", Ct))!.Status);
    }

    [Fact]
    public async Task Run_parts_are_never_found_by_scanning_the_table()
    {
        // Planlayıcının taramayı ucuz bulduğu durum: istatistikleri güncel, birkaç satırlık tablo.
        var flow = new FlowRef(Realm, "parts", Guid.NewGuid());
        var one = new Blob(new byte[] { 1 }, new BlobFormat(BlobFormat.Protobuf, 1));
        var snapshot = new FlowSnapshot(flow, "req", FlowRunStatus.Running, 1, DateTimeOffset.UnixEpoch, 1, 3, 0, one,
            new Dictionary<long, Blob> { [1] = one, [2] = one }, new Dictionary<string, Blob>(), new Dictionary<long, Blob>(), []);
        Assert.Equal(FlowWriteOutcome.Committed, (await Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.BrandNew, snapshot), Ct)).Outcome);
        await ExecuteAsync("VACUUM ANALYZE flow_part");
        var before = await ScansAsync();

        var mutation = new FlowMutation(flow, 1, FlowRunStatus.Running, 1, 10, 0, one, new Dictionary<long, Blob>(), [1],
            new Dictionary<string, Blob>(), [], new Dictionary<long, Blob>(), [], one, false, []);
        Assert.Equal(FlowWriteOutcome.Committed, await Stores.Flows.UpdateAsync(new(Cell, Epoch, FlowUpdateMode.UpdateCurrent, mutation), Ct));
        Assert.Equal([2L], (await Stores.Flows.GetAsync(Cell, flow, Ct))!.Snapshot.Steps.Keys);
        Assert.Equal(FlowWriteOutcome.Committed, await Stores.Flows.DeleteRunAsync(new(Cell, Epoch, flow, 2, []), Ct));

        var after = await ScansAsync();
        Assert.Equal(before.Table, after.Table);
        Assert.True(after.Index >= before.Index + 3); // parça silme, yükleme, run silme

        // Ayar transaction'la biter: havuzdaki bağlantıda kalmaz.
        await using var show = _db!.CreateCommand("SHOW enable_seqscan");
        Assert.Equal("on", await show.ExecuteScalarAsync(Ct));

        async Task ExecuteAsync(string sql)
        {
            await using var command = _db!.CreateCommand(sql);
            await command.ExecuteNonQueryAsync(Ct);
        }

        async Task<(long Table, long Index)> ScansAsync()
        {
            _db!.Clear(); // kapanan bağlantılar istatistiklerini yazar
            (long, long)? last = null;
            for (int stable = 0; stable < 5;)
            {
                await Task.Delay(100, Ct);
                await using var select = _db.CreateCommand("SELECT seq_scan, COALESCE(idx_scan, 0) FROM pg_stat_user_tables WHERE relname = 'flow_part'");
                await using var r = await select.ExecuteReaderAsync(Ct);
                Assert.True(await r.ReadAsync(Ct));
                var now = (r.GetInt64(0), r.GetInt64(1));
                stable = now == last ? stable + 1 : 0;
                last = now;
            }
            return last!.Value;
        }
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

/// <summary>Lane sözleşmesi PostgreSQL'de.</summary>
[Collection(PostgresCollection.Name)]
public sealed class PostgresLaneStoreTests(PostgresFixture fixture) : LaneStoreContract
{
    private NpgsqlDataSource? _db;

    protected override async Task<ILaneStore> CreateStoreAsync()
    {
        _db = await fixture.CreateMigratedDatabaseAsync();
        return new PostgresLaneStore(_db);
    }

    protected override async Task<ILaneStore?> CreateStoreWithLegacyTasksAsync(LaneKey lane, IReadOnlyList<LaneTask> tasks)
    {
        var db = await fixture.CreateMigratedDatabaseAsync(version: 3); // subqueue'dan önceki şema
        _legacy.Add(db);
        await using var conn = await db.OpenConnectionAsync(Ct);
        foreach (var task in tasks)
        {
            await using var insert = new NpgsqlCommand(
                "INSERT INTO lane_task (realm_id, lane_name, lane_kind, task_no, payload, payload_codec, payload_ver) " +
                "VALUES ($1, $2, $3, $4, $5, $6, $7)", conn);
            insert.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = lane.Realm.Value });
            insert.Parameters.Add(new NpgsqlParameter<string> { TypedValue = lane.Name });
            insert.Parameters.Add(new NpgsqlParameter<short> { TypedValue = (short)lane.Kind });
            insert.Parameters.Add(new NpgsqlParameter<long> { TypedValue = task.TaskNo });
            insert.Parameters.Add(new NpgsqlParameter<byte[]> { TypedValue = task.Payload.Data.ToArray() });
            insert.Parameters.Add(new NpgsqlParameter<short> { TypedValue = task.Payload.Format.Codec });
            insert.Parameters.Add(new NpgsqlParameter<int> { TypedValue = task.Payload.Format.Version });
            await insert.ExecuteNonQueryAsync(Ct);
        }
        await using var session = new PostgresSchemaSession(conn);
        var runner = new MigrationRunner(PostgresSchema.Steps, TimeProvider.System);
        await runner.MigrateAsync(session, runner.LatestVersion, contractGateOpen: true, Ct);
        return new PostgresLaneStore(db);
    }

    private readonly List<NpgsqlDataSource> _legacy = [];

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

/// <summary>Üyelik sözleşmesi PostgreSQL'de.</summary>
[Collection(PostgresCollection.Name)]
public sealed class PostgresMembershipStoreTests(PostgresFixture fixture) : MembershipStoreContract
{
    private NpgsqlDataSource? _db;

    protected override async Task<IMembershipStore> CreateStoreAsync()
    {
        _db = await fixture.CreateMigratedDatabaseAsync();
        return new PostgresMembershipStore(_db);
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

/// <summary>Küme ayarları sözleşmesi PostgreSQL'de.</summary>
[Collection(PostgresCollection.Name)]
public sealed class PostgresClusterSettingsStoreTests(PostgresFixture fixture) : ClusterSettingsStoreContract
{
    private NpgsqlDataSource? _db;

    protected override async Task<IClusterSettingsStore> CreateStoreAsync()
    {
        _db = await fixture.CreateMigratedDatabaseAsync();
        return new PostgresClusterSettingsStore(_db);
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

/// <summary>Görünürlük deposu sözleşmesi PostgreSQL'de.</summary>
[Collection(PostgresCollection.Name)]
public sealed class PostgresCatalogStoreTests(PostgresFixture fixture) : CatalogStoreContract
{
    private NpgsqlDataSource? _db;

    protected override async Task<ICatalogStore> CreateStoreAsync()
    {
        _db = await fixture.CreateMigratedDatabaseAsync();
        return new PostgresCatalogStore(_db);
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

/// <summary>Nexus endpoint deposu sözleşmesi PostgreSQL'de.</summary>
[Collection(PostgresCollection.Name)]
public sealed class PostgresNexusEndpointStoreTests(PostgresFixture fixture) : NexusEndpointStoreContract
{
    private NpgsqlDataSource? _db;

    protected override async Task<INexusEndpointStore> CreateStoreAsync()
    {
        _db = await fixture.CreateMigratedDatabaseAsync();
        return new PostgresNexusEndpointStore(_db);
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
