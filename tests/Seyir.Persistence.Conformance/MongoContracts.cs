using MongoDB.Bson;
using MongoDB.Driver;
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
