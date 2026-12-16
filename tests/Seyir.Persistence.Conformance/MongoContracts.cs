using MongoDB.Bson;
using MongoDB.Driver;
using Seyir.Core;
using Seyir.Core.Ports;
using Seyir.Core.Visibility;
using Seyir.Persistence.Mongo;
using Testcontainers.MongoDb;

namespace Seyir.Persistence.Conformance;

/// <summary>
/// Testlerin tamamı için tek bir MongoDB konteyneri (tek düğümlü replica set: transaction için gerekli); her test kendi
/// veritabanını açar. Docker yoksa testler atlanmaz, başarısız olur (PostgreSQL ile aynı).
/// </summary>
public sealed class MongoFixture : IAsyncLifetime
{
    private readonly MongoDbContainer _container = new MongoDbBuilder("mongo:8.0").WithReplicaSet("rs0").Build();

    public async ValueTask InitializeAsync() => await _container.StartAsync();

    public async ValueTask DisposeAsync() => await _container.DisposeAsync();

    public string ConnectionString => _container.GetConnectionString();

    /// <summary>Boş bir veritabanı için bağlam açar.</summary>
    public Task<MongoContext> CreateContextAsync(MongoStoreOptions? options = null) =>
        MongoContext.OpenAsync(ConnectionString, (options ?? new MongoStoreOptions()) with { Database = $"seyir_{Guid.NewGuid():N}" }, Ct);

    /// <summary>Boş bir veritabanı açar ve migration'ları uygular.</summary>
    public async Task<MongoContext> CreateMigratedAsync(MongoStoreOptions? options = null)
    {
        var db = await CreateContextAsync(options);
        await using var session = new MongoSchemaSession(db);
        var runner = new MigrationRunner(MongoSchema.Steps, TimeProvider.System);
        await runner.MigrateAsync(session, runner.LatestVersion, contractGateOpen: true, Ct);
        return db;
    }
}

[CollectionDefinition(Name)]
public sealed class MongoCollection : ICollectionFixture<MongoFixture>
{
    public const string Name = "mongo";
}

/// <summary>Adaptörün dayandığı sürücü ve sunucu davranışları (sürüm yükseltmesinde ilk bakılacak yer).</summary>
[Collection(MongoCollection.Name)]
public sealed class MongoDriverAssumptionTests(MongoFixture fixture)
{
    [Fact]
    public async Task Client_bulk_write_spans_collections_inside_a_transaction()
    {
        var db = await fixture.CreateContextAsync();
        await db.Collection("a").InsertOneAsync(new BsonDocument { { "_id", 1 }, { "v", 1 } }, cancellationToken: Ct);
        await db.Database.CreateCollectionAsync("b", cancellationToken: Ct);

        // Koşul tutmadı: gövde iptal eder, sonraki yazılar da geri alınır.
        bool committed = await RunAsync(db, expected: 2);
        Assert.False(committed);
        Assert.Equal(0, await db.Collection("b").CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty, cancellationToken: Ct));

        // Koşul tuttu: iki koleksiyon birlikte yazılır.
        committed = await RunAsync(db, expected: 1);
        Assert.True(committed);
        Assert.Equal(1, await db.Collection("b").CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty, cancellationToken: Ct));
        Assert.Equal(2, (await db.Collection("a").Find(new BsonDocument("_id", 1)).FirstAsync(Ct))["v"].AsInt32);
    }

    [Fact]
    public async Task Standalone_check_accepts_a_replica_set()
    {
        var db = await fixture.CreateContextAsync();
        Assert.NotNull(db.Database);
    }

    private static Task<bool> RunAsync(MongoContext db, int expected) =>
        MongoTransactions.RunAsync(db, db.DurableTxn, async (s, c) =>
        {
            BulkWriteModel[] models =
            [
                new BulkWriteUpdateOneModel<BsonDocument>(db.Namespace("a"),
                    new BsonDocument { { "_id", 1 }, { "v", expected } }, new BsonDocument("$inc", new BsonDocument("v", 1))),
                new BulkWriteInsertOneModel<BsonDocument>(db.Namespace("b"), new BsonDocument("x", 1)),
            ];
            var result = await db.Client.BulkWriteAsync(s, models, new ClientBulkWriteOptions { IsOrdered = true, VerboseResult = true }, c);
            if (result.UpdateResults[0].MatchedCount == 0)
            {
                await s.AbortTransactionAsync(c);
                return false;
            }
            return true;
        }, Ct);
}

[Collection(MongoCollection.Name)]
public sealed class MongoMigrationTests(MongoFixture fixture)
{
    [Fact]
    public async Task Migrating_twice_is_a_no_op_and_records_every_step()
    {
        var db = await fixture.CreateMigratedAsync();
        await using var session = new MongoSchemaSession(db);
        var runner = new MigrationRunner(MongoSchema.Steps, TimeProvider.System);
        var plan = await runner.MigrateAsync(session, runner.LatestVersion, contractGateOpen: true, Ct);
        Assert.Empty(plan.Pending);
        Assert.Equal(runner.LatestVersion, plan.CurrentVersion);
        var applied = await session.GetAppliedAsync(Ct);
        Assert.Equal(MongoSchema.Steps.Select(s => (s.Version, s.Checksum)), applied.OrderBy(a => a.Key).Select(a => (a.Key, a.Value.Checksum)));
    }

    [Fact]
    public async Task Baseline_creates_collections_and_indexes()
    {
        var db = await fixture.CreateMigratedAsync();
        var names = await (await db.Database.ListCollectionNamesAsync(cancellationToken: Ct)).ToListAsync(Ct);
        Assert.Subset(names.ToHashSet(), MongoSchema.Baseline.Collections.ToHashSet());
        var indexes = await (await db.Collection("namespaces").Indexes.ListAsync(Ct)).ToListAsync(Ct);
        Assert.Contains(indexes, i => i["name"] == "namespaces_name" && i["unique"].ToBoolean());
    }

    [Fact]
    public async Task Schema_lock_is_exclusive_until_released()
    {
        var db = await fixture.CreateMigratedAsync();
        await using (var first = new MongoSchemaSession(db))
        {
            await first.AcquireLockAsync(Ct);
            await using var second = new MongoSchemaSession(db, lockTimeout: TimeSpan.FromSeconds(2));
            await Assert.ThrowsAsync<TimeoutException>(() => second.AcquireLockAsync(Ct).AsTask());
        }
        await using var third = new MongoSchemaSession(db, lockTimeout: TimeSpan.FromSeconds(2));
        await third.AcquireLockAsync(Ct);
    }

    [Fact]
    public async Task Uncommitted_session_records_nothing()
    {
        var db = await fixture.CreateContextAsync();
        await using (var session = new MongoSchemaSession(db))
        {
            await session.AcquireLockAsync(Ct);
            await MongoSchema.Baseline.ApplyAsync(session, Ct);
            await session.RecordAppliedAsync(MongoSchema.Baseline, TimeSpan.Zero, Ct);
        }
        await using var check = new MongoSchemaSession(db);
        Assert.Empty(await check.GetAppliedAsync(Ct));
    }
}

[Collection(MongoCollection.Name)]
public sealed class MongoCellLeaseStoreTests(MongoFixture fixture) : CellLeaseStoreContract
{
    protected override async Task<ICellLeaseStore> CreateStoreAsync() => new MongoCellLeaseStore(await fixture.CreateMigratedAsync());
}

[Collection(MongoCollection.Name)]
public sealed class MongoStoreSetTests(MongoFixture fixture) : StoreSetContract
{
    protected override async Task<StoreSet> CreateStoresAsync()
    {
        var db = await fixture.CreateMigratedAsync();
        return new StoreSet(new MongoCellLeaseStore(db), new MongoFlowStore(db), new MongoJournalStore(db), new MongoCellQueueStore(db));
    }
}

[Collection(MongoCollection.Name)]
public sealed class MongoLaneStoreTests(MongoFixture fixture) : LaneStoreContract
{
    protected override async Task<ILaneStore> CreateStoreAsync() => new MongoLaneStore(await fixture.CreateMigratedAsync());

    /// <summary>Mongo adımı veri taşımaz: eski biçimli belgeler (<c>_id: {r, n, k, t}</c>) olduğu gibi kalır.</summary>
    protected override async Task<ILaneStore?> CreateStoreWithLegacyTasksAsync(LaneKey lane, IReadOnlyList<LaneTask> tasks)
    {
        var db = await fixture.CreateMigratedAsync();
        await db.Collection(MongoNames.LaneTask).InsertManyAsync(tasks.Select(t => new BsonDocument
        {
            { "_id", new BsonDocument { { "r", MongoKeys.Uuid(lane.Realm.Value) }, { "n", lane.Name }, { "k", (int)lane.Kind }, { "t", t.TaskNo } } },
            { "p", MongoKeys.Blob(t.Payload) },
        }), cancellationToken: Ct);
        return new MongoLaneStore(db);
    }
}

/// <summary>MongoDB'ye özgü: kademeli yükseltmede eski sürüm düğümlerin okuyabildiği <c>_id</c> biçimi.</summary>
[Collection(MongoCollection.Name)]
public sealed class MongoLaneTaskIdTests(MongoFixture fixture)
{

    [Fact]
    public async Task Default_level_tasks_without_pass_keep_the_format_older_nodes_read()
    {
        var db = await fixture.CreateMigratedAsync();
        var store = new MongoLaneStore(db);
        var lane = new LaneKey(new RealmId(Guid.NewGuid()), "orders", LaneKind.Turn);
        var epoch = await store.AcquireAsync(lane, Ct);
        var payload = new Blob(new byte[] { 1 }, new BlobFormat(BlobFormat.Protobuf, 1));
        Assert.True(await store.AppendAsync(lane, epoch,
            [new LaneTask(1, payload, LaneSubqueues.Default, 0), new LaneTask(2, payload, 1, 0), new LaneTask(3, payload, LaneSubqueues.Default, 5),
             new LaneTask(4, payload, 5, 0)], Ct));

        var ids = (await db.Collection(MongoNames.LaneTask).Find(new BsonDocument("_id.n", "orders")).ToListAsync(Ct))
            .ToDictionary(d => d["_id"]["t"].AsInt64, d => string.Join(",", d["_id"].AsBsonDocument.Names));
        Assert.Equal("r,n,k,t", ids[1]); // öncelikten önceki biçim
        Assert.Equal("r,n,k,q,a,t", ids[2]);
        Assert.Equal("r,n,k,u,a,t", ids[3]);
        Assert.Equal("r,n,k,u,a,t", ids[4]);
    }
}

[Collection(MongoCollection.Name)]
public sealed class MongoMembershipStoreTests(MongoFixture fixture) : MembershipStoreContract
{
    protected override async Task<IMembershipStore> CreateStoreAsync() => new MongoMembershipStore(await fixture.CreateMigratedAsync());
}

[Collection(MongoCollection.Name)]
public sealed class MongoClusterSettingsStoreTests(MongoFixture fixture) : ClusterSettingsStoreContract
{
    protected override async Task<IClusterSettingsStore> CreateStoreAsync() => new MongoClusterSettingsStore(await fixture.CreateMigratedAsync());
}

/// <summary>Mongo'ya özgü flow yazısı davranışları: belge sınırı ve aynı şeride düşen eşzamanlı yazılar.</summary>
[Collection(MongoCollection.Name)]
public sealed class MongoFlowStoreTests(MongoFixture fixture)
{
    private static readonly BlobFormat Pb = new(BlobFormat.Protobuf, 1);
    private static readonly CellId Cell = new(2);
    private static readonly RealmId Realm = new(Guid.Parse("11111111-2222-3333-4444-555555555555"));

    [Fact]
    public async Task A_state_over_the_document_limit_is_rejected_as_too_large_and_writes_nothing()
    {
        var (db, flows, epoch) = await OpenAsync(new MongoStoreOptions());
        var snap = Snapshot("big");
        Assert.Equal(FlowWriteOutcome.Committed, (await flows.CreateAsync(new(Cell, epoch, FlowCreateMode.BrandNew, snap), Ct)).Outcome);

        var huge = new Blob(new byte[17 * 1024 * 1024], Pb);
        await Assert.ThrowsAsync<StateTooLargeException>(() => flows.UpdateAsync(new(Cell, epoch, FlowUpdateMode.UpdateCurrent,
            Mutation(snap.Flow, 1, new Dictionary<long, Blob> { [1] = huge })), Ct).AsTask());
        Assert.Equal(1, (await flows.GetAsync(Cell, snap.Flow, Ct))!.Snapshot.StateVersion);

        // Belge küçük yazılarla büyüyüp sınırı aşarsa da (sunucu: güncellenen belge çok büyük) aynı hata.
        var part = new Blob(new byte[6 * 1024 * 1024], Pb);
        for (long v = 1; v <= 2; v++)
        {
            Assert.Equal(FlowWriteOutcome.Committed, await flows.UpdateAsync(new(Cell, epoch, FlowUpdateMode.UpdateCurrent,
                Mutation(snap.Flow, v, new Dictionary<long, Blob> { [v] = part })), Ct));
        }
        await Assert.ThrowsAsync<StateTooLargeException>(() => flows.UpdateAsync(new(Cell, epoch, FlowUpdateMode.UpdateCurrent,
            Mutation(snap.Flow, 3, new Dictionary<long, Blob> { [3] = part })), Ct).AsTask());
        Assert.Equal(3, (await flows.GetAsync(Cell, snap.Flow, Ct))!.Snapshot.StateVersion);
        Assert.NotNull(db);
    }

    [Fact]
    public async Task Concurrent_writes_of_flows_sharing_a_stripe_all_commit()
    {
        // Tek şerit: bütün yazılar aynı fence belgesine yazar, WriteConflict alır ve sürücünün döngüsünde yeniden denenir.
        var (_, flows, epoch) = await OpenAsync(new MongoStoreOptions { FenceStripes = 1 });
        var snaps = Enumerable.Range(0, 8).Select(i => Snapshot($"stripe-{i}")).ToArray();
        foreach (var s in snaps)
        {
            await flows.CreateAsync(new(Cell, epoch, FlowCreateMode.BrandNew, s), Ct);
        }
        var outcomes = await Task.WhenAll(snaps.SelectMany(s => Enumerable.Range(1, 3).Select(v => (s, v))).GroupBy(x => x.s).Select(async g =>
        {
            var results = new List<FlowWriteOutcome>();
            foreach (var (s, v) in g)
            {
                results.Add(await flows.UpdateAsync(new(Cell, epoch, FlowUpdateMode.UpdateCurrent,
                    Mutation(s.Flow, v, new Dictionary<long, Blob> { [v] = new(new[] { (byte)v }, Pb) })), Ct));
            }
            return results;
        }));
        Assert.All(outcomes.SelectMany(o => o), o => Assert.Equal(FlowWriteOutcome.Committed, o));
        foreach (var s in snaps)
        {
            Assert.Equal(4, (await flows.GetAsync(Cell, s.Flow, Ct))!.Snapshot.StateVersion);
        }
    }

    private async Task<(MongoContext Db, MongoFlowStore Flows, Epoch Epoch)> OpenAsync(MongoStoreOptions options)
    {
        var db = await fixture.CreateMigratedAsync(options);
        var leases = new MongoCellLeaseStore(db);
        var empty = new Blob(ReadOnlyMemory<byte>.Empty, Pb);
        await leases.GetOrCreateAsync(Cell, () => empty, Ct);
        await leases.UpdateAsync(Cell, new Epoch(0), new Epoch(1), Guid.CreateVersion7(), empty, Ct);
        return (db, new MongoFlowStore(db), new Epoch(1));
    }

    private static FlowSnapshot Snapshot(string flowId) =>
        new(new FlowRef(Realm, flowId, Guid.CreateVersion7()), "req", FlowRunStatus.Running, 1, DateTimeOffset.UnixEpoch, 1, 3, 0,
            new Blob(new byte[] { 1 }, Pb), new Dictionary<long, Blob>(), new Dictionary<string, Blob>(), new Dictionary<long, Blob>(), []);

    private static FlowMutation Mutation(FlowRef flow, long expected, Dictionary<long, Blob> steps) =>
        new(flow, expected, FlowRunStatus.Running, 1, 10, 0, new Blob(new byte[] { 2 }, Pb), steps, [], new Dictionary<string, Blob>(), [],
            new Dictionary<long, Blob>(), [], null, false, []);
}

/// <summary>Fence şeritleri: kira değişimi devam eden bir fence'li yazıyı bekler; devraldıktan sonra eski epoch yazamaz.</summary>
[Collection(MongoCollection.Name)]
public sealed class MongoFenceTests(MongoFixture fixture)
{
    private static readonly Blob Empty = new(ReadOnlyMemory<byte>.Empty, new BlobFormat(BlobFormat.Protobuf, 1));

    [Fact]
    public async Task Lease_change_waits_for_an_in_flight_fenced_write_and_fences_it_afterwards()
    {
        var db = await fixture.CreateMigratedAsync(new MongoStoreOptions { FenceStripes = 4 });
        var leases = new MongoCellLeaseStore(db);
        var cell = new CellId(3);
        await leases.GetOrCreateAsync(cell, () => Empty, Ct);
        Assert.True((await leases.UpdateAsync(cell, new Epoch(0), new Epoch(1), Guid.CreateVersion7(), Empty, Ct)).IsHeld);

        // Eski sahip epoch 1 ile bir yazı başlatır ama henüz commit etmez.
        using var session = await db.Client.StartSessionAsync(cancellationToken: Ct);
        session.StartTransaction(db.DurableTxn);
        var check = await db.Client.BulkWriteAsync(session, [MongoFence.CheckModel(db, cell, new Epoch(1), stripe: 2)], MongoFence.Verbose, Ct);
        Assert.Equal(1, check.UpdateResults[0].MatchedCount);

        // Yeni sahip devralmaya çalışır: aynı şeride yazdığı için eski yazı bitene kadar ilerleyemez.
        var takeover = leases.UpdateAsync(cell, new Epoch(1), new Epoch(2), Guid.CreateVersion7(), Empty, Ct).AsTask();
        await Task.Delay(500, Ct);
        Assert.False(takeover.IsCompleted);

        await session.CommitTransactionAsync(Ct);
        Assert.True((await takeover).IsHeld);

        // Devraldıktan sonra eski epoch'la başlayan yazı şeridi eşleştiremez: kira kaybı.
        bool stale = await MongoTransactions.RunAsync(db, db.DurableTxn, async (s, c) =>
        {
            var r = await db.Client.BulkWriteAsync(s, [MongoFence.CheckModel(db, cell, new Epoch(1), stripe: 0)], MongoFence.Verbose, c);
            return r.UpdateResults[0].MatchedCount == 1;
        }, Ct);
        Assert.False(stale);
    }

    [Fact]
    public async Task Raising_the_stripe_count_adds_stripes_at_the_next_lease_change()
    {
        var context = await fixture.CreateMigratedAsync(new MongoStoreOptions { FenceStripes = 2 });
        var cell = new CellId(1);
        await new MongoCellLeaseStore(context).GetOrCreateAsync(cell, () => Empty, Ct);

        var wider = new MongoContext(context.Client, context.Options with { FenceStripes = 5 });
        Assert.True((await new MongoCellLeaseStore(wider).UpdateAsync(cell, new Epoch(0), new Epoch(1), Guid.CreateVersion7(), Empty, Ct)).IsHeld);
        var stripes = await wider.Collection("cell_fence").Find(new BsonDocument()).ToListAsync(Ct);
        Assert.Equal(5, stripes.Count);
        Assert.All(stripes, s => Assert.Equal(1L, s["epoch"].AsInt64));
    }
}

[Collection(MongoCollection.Name)]
public sealed class MongoCatalogStoreTests(MongoFixture fixture) : CatalogStoreContract
{
    protected override async Task<ICatalogStore> CreateStoreAsync() => new MongoCatalogStore(await fixture.CreateMigratedAsync());
}

/// <summary>Görünürlük filtreleri kısmi indeksleri kullanabiliyor mu (PostgreSQL'deki <c>PostgresCatalogPlanTests</c>'in karşılığı).</summary>
[Collection(MongoCollection.Name)]
public sealed class MongoCatalogPlanTests(MongoFixture fixture) : IAsyncLifetime
{
    private static readonly RealmId Realm = new(Guid.Parse("21212121-4343-6565-8787-090909090909"));
    private static readonly DateTimeOffset Now = new(2026, 12, 3, 12, 0, 0, TimeSpan.Zero);
    private MongoContext _db = null!;

    public async ValueTask InitializeAsync()
    {
        _db = await fixture.CreateMigratedAsync();
        // 4 000 run; yalnızca %1'inde search attribute ve parent var, yarısı kapanmış.
        var entries = Enumerable.Range(1, 4000).Select(i =>
        {
            var start = Now.AddSeconds(-i);
            bool closed = i % 2 == 0;
            string? attributes = i % 100 == 0
                ? $$"""{"Keyword01":"k{{i % 5}}","Int01":{{i}},"Bool01":true,"Double01":{{i * 1.5}},"Datetime01":{{i}},"KeywordList01":["a{{i % 3}}"],"Text01":"hello w{{i}}","BatcherUser":"u"}"""
                : null;
            return new CatalogEntry(Realm, "wf-" + i, Guid.CreateVersion7(), 1, "Flow", "q", closed ? 2 : 1, start, start, closed ? Now : null,
                closed ? 10 : null, null, closed ? i * 1_000_000_000L : null, i % 100 == 0 ? "parent-" + i : null, null, "wf-" + i, "r", attributes,
                new Blob(new byte[] { 1 }, new BlobFormat(BlobFormat.Protobuf, 1)));
        }).ToList();
        await new MongoCatalogStore(_db).UpsertManyAsync(entries, Ct);
    }

    public ValueTask DisposeAsync() => ValueTask.CompletedTask;

    [Theory]
    [InlineData("Keyword01 = 'k1'", "vis_by_keyword01")]
    [InlineData("Keyword01 IN ('k1', 'k2')", "vis_by_keyword01")]
    [InlineData("Keyword01 STARTS_WITH 'k'", "vis_by_keyword01")]
    [InlineData("Int01 > 10", "vis_by_int01")]
    [InlineData("Int01 BETWEEN 100 AND 300", "vis_by_int01")]
    [InlineData("Bool01 = true", "vis_by_bool01")]
    [InlineData("Double01 >= 3", "vis_by_double01")]
    [InlineData("Datetime01 > '1970-01-01T00:00:00Z'", "vis_by_datetime01")]
    [InlineData("KeywordList01 = 'a1'", "vis_by_keywordlist01")]
    [InlineData("KeywordList01 IN ('a1', 'a2')", "vis_by_keywordlist01")]
    [InlineData("Text01 = 'hello'", "vis_by_text01")]
    [InlineData("BatcherUser = 'u'", "vis_by_batcheruser")]
    [InlineData("ParentWorkflowId = 'parent-100'", "vis_by_parent_workflow_id")]
    [InlineData("ExecutionDuration > '3990s'", "vis_by_execution_duration")]
    public async Task Search_attribute_filters_use_the_partial_indexes(string query, string index)
    {
        var filter = VisibilityQueries.Parse(query, null, Now).Filter;
        var find = new BsonDocument
        {
            { "find", MongoNames.Visibility },
            { "filter", MongoCatalogStore.ListFilter(new CatalogListRequest(Realm, 100, null, filter)) },
            { "sort", new BsonDocument { { "ck", -1 }, { "start_time", -1 }, { "_id.u", -1 } } },
            { "limit", 101 },
        };
        var plan = await _db.Database.RunCommandAsync<BsonDocument>(
            new BsonDocument { { "explain", find }, { "verbosity", "queryPlanner" } }, cancellationToken: Ct);
        Assert.Contains(index, plan["queryPlanner"]["winningPlan"].ToJson(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task Documents_without_attributes_are_not_in_the_partial_indexes()
    {
        var stats = await _db.Database.RunCommandAsync<BsonDocument>(
            new BsonDocument { { "validate", MongoNames.Visibility }, { "full", false } }, cancellationToken: Ct);
        var keys = stats["keysPerIndex"].AsBsonDocument;
        Assert.Equal(40, keys["vis_by_keyword01"].ToInt64());
        Assert.Equal(40, keys["vis_by_text01"].ToInt64() / 2); // iki kelime: "hello", "w<i>"
        Assert.Equal(2000, keys["vis_by_history_length"].ToInt64());
        Assert.Equal(4000, keys["vis_by_division"].ToInt64());
    }
}

[Collection(MongoCollection.Name)]
public sealed class MongoNexusEndpointStoreTests(MongoFixture fixture) : NexusEndpointStoreContract
{
    protected override async Task<INexusEndpointStore> CreateStoreAsync() => new MongoNexusEndpointStore(await fixture.CreateMigratedAsync());
}
