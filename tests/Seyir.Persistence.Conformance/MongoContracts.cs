using MongoDB.Bson;
using MongoDB.Driver;
using Seyir.Core;
using Seyir.Core.Ports;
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
