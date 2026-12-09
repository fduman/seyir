using MongoDB.Bson;
using MongoDB.Driver;
using Seyir.Core;
using Seyir.Core.Ports;

namespace Seyir.Persistence.Mongo;

/// <summary>
/// ICellLeaseStore'un MongoDB uygulaması (Temporal: ShardStore). Kira belgesi <c>{_id: cell, epoch, owner, state}</c>.
/// Kira değişimi tek transaction'da kira belgesini <c>epoch</c> koşuluyla ve cell'in bütün fence şeritlerini yeni epoch'a
/// yazar (<see cref="MongoFence"/>). Böylece şeride yazan devam eden bir flow yazısıyla çarpışır ve ikisi sıralanır:
/// PostgreSQL'deki <c>FOR SHARE</c> / <c>UPDATE</c> etkileşiminin karşılığı.
/// </summary>
public sealed class MongoCellLeaseStore(MongoContext db) : ICellLeaseStore
{
    private readonly IMongoCollection<BsonDocument> _leases = db.Collection(MongoNames.CellLease);

    public async ValueTask<CellLease> GetOrCreateAsync(CellId cell, Func<Blob> initialState, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(initialState);
        var existing = await ReadAsync(cell, ct);
        if (existing is not null)
        {
            return existing.Value;
        }

        // Kira ve şeritleri birlikte, yoksa ekle ($setOnInsert): yarışı kim kazanırsa kazansın tek kayıt kalır ve ikinci
        // çağrı hiçbir şeyi değiştirmez. Transaction: yarıda kalırsa şeritsiz kira kalmasın.
        var state = initialState();
        await MongoTransactions.RunAsync(db, db.DurableTxn, async (s, c) =>
        {
            var models = new List<BulkWriteModel>(db.Options.FenceStripes + 1)
            {
                new BulkWriteUpdateOneModel<BsonDocument>(db.Namespace(MongoNames.CellLease), new BsonDocument("_id", cell.Value),
                    new BsonDocument("$setOnInsert", new BsonDocument
                    {
                        { "epoch", 0L },
                        { "owner", MongoKeys.Uuid(Guid.Empty) },
                        { "state", MongoKeys.Blob(state) },
                    }), isUpsert: true),
            };
            models.AddRange(MongoFence.CreateModels(db, cell, new Epoch(0)));
            await db.Client.BulkWriteAsync(s, models, MongoFence.Ordered, c);
            return true;
        }, ct);

        return await ReadAsync(cell, ct) ?? throw new InvalidOperationException($"Cell {cell} vanished after insert.");
    }

    public async ValueTask<LeaseResult> UpdateAsync(CellId cell, Epoch expected, Epoch nextEpoch, Guid owner, Blob state, CancellationToken ct)
    {
        bool held = await MongoTransactions.RunAsync(db, db.DurableTxn, async (s, c) =>
        {
            // Şerit sayısı artırıldıysa eksik şeritler yeni epoch'la eklenir (var olanlarda $setOnInsert etkisizdir).
            var models = new List<BulkWriteModel>(db.Options.FenceStripes + 2)
            {
                new BulkWriteUpdateOneModel<BsonDocument>(db.Namespace(MongoNames.CellLease),
                    new BsonDocument { { "_id", cell.Value }, { "epoch", expected.Value } },
                    new BsonDocument("$set", new BsonDocument
                    {
                        { "epoch", nextEpoch.Value },
                        { "owner", MongoKeys.Uuid(owner) },
                        { "state", MongoKeys.Blob(state) },
                    })),
                MongoFence.MoveModel(db, cell, nextEpoch),
            };
            models.AddRange(MongoFence.CreateModels(db, cell, nextEpoch));
            var result = await db.Client.BulkWriteAsync(s, models, MongoFence.Verbose, c);
            if (result.UpdateResults[0].MatchedCount == 0)
            {
                await s.AbortTransactionAsync(c);
                return false;
            }
            return true;
        }, ct);

        if (held)
        {
            return LeaseResult.Held(nextEpoch);
        }
        var actual = await ReadAsync(cell, ct);
        return LeaseResult.Lost(actual?.Epoch ?? new Epoch(-1));
    }

    public async ValueTask<LeaseResult> AssertLeaseAsync(CellId cell, Epoch expected, Guid owner, CancellationToken ct)
    {
        var actual = await ReadAsync(cell, ct);
        return actual is { } lease && lease.Epoch == expected && lease.Owner == owner
            ? LeaseResult.Held(expected)
            : LeaseResult.Lost(actual?.Epoch ?? new Epoch(-1));
    }

    private async ValueTask<CellLease?> ReadAsync(CellId cell, CancellationToken ct)
    {
        var doc = await _leases.Find(new BsonDocument("_id", cell.Value)).FirstOrDefaultAsync(ct);
        return doc is null
            ? null
            : new CellLease(cell, new Epoch(doc["epoch"].AsInt64), MongoKeys.AsGuid(doc["owner"]), MongoKeys.AsBlob(doc["state"]));
    }
}

/// <summary>
/// Fence şeritleri: cell başına <see cref="MongoStoreOptions.FenceStripes"/> belge, <c>{_id: {c, s}, epoch, w}</c>.
/// Mongo'da paylaşımlı kilit yoktur ve transaction snapshot okur: kira belgesini yalnızca okumak, snapshot'tan sonra commit
/// edilen bir kira değişimini fark etmez (Temporal MongoDB plugin'i de fence'i bu yüzden yazıyla yapar). Bu yüzden
/// cell'e yazan her transaction bir şeride <c>{epoch: beklenen}</c> koşuluyla <c>$inc w</c> yazar; kira değişimi bütün
/// şeritleri yazar. Aynı belgeye iki yazı WriteConflict'tir: biri yeniden denenir ve sıra PostgreSQL'deki gibi kesinleşir.
/// Şerit, aynı cell'in birbirinden bağımsız eşzamanlı yazılarının birbirine çarpmasını azaltır (cell sayısı varsayılan 16).
/// </summary>
internal static class MongoFence
{
    public static readonly ClientBulkWriteOptions Ordered = new() { IsOrdered = true };
    public static readonly ClientBulkWriteOptions Verbose = new() { IsOrdered = true, VerboseResult = true };

    /// <summary>Şerit seçimi. Kararlı olması gerekmez (doğruluk hangi şeride yazıldığına bağlı değil); aynı flow'un yazıları aynı şeride düşer.</summary>
    public static int StripeOf(MongoContext db, RealmId realm, string flowId) =>
        (int)((uint)HashCode.Combine(realm.Value, StringComparer.Ordinal.GetHashCode(flowId)) % (uint)db.Options.FenceStripes);

    public static int AnyStripe(MongoContext db) => Random.Shared.Next(db.Options.FenceStripes);

    private static BsonDocument Id(CellId cell, int stripe) => new() { { "c", cell.Value }, { "s", stripe } };

    /// <summary>Koşul: şeridin epoch'u <paramref name="epoch"/>. Eşleşme yoksa kira kaybedilmiştir.</summary>
    public static BulkWriteUpdateOneModel<BsonDocument> CheckModel(MongoContext db, CellId cell, Epoch epoch, int stripe) =>
        new(db.Namespace(MongoNames.CellFence),
            new BsonDocument { { "_id", Id(cell, stripe) }, { "epoch", epoch.Value } },
            new BsonDocument("$inc", new BsonDocument("w", 1L)));

    /// <summary>Kira değişimi: cell'in bütün şeritleri (<c>_id</c> aralığı: <c>{c}</c> &lt;= <c>{c, s}</c> &lt; <c>{c+1}</c>).</summary>
    public static BulkWriteUpdateManyModel<BsonDocument> MoveModel(MongoContext db, CellId cell, Epoch next) =>
        new(db.Namespace(MongoNames.CellFence),
            new BsonDocument("_id", new BsonDocument
            {
                { "$gte", new BsonDocument("c", cell.Value) },
                { "$lt", new BsonDocument("c", cell.Value + 1) },
            }),
            new BsonDocument("$set", new BsonDocument("epoch", next.Value)));

    /// <summary>Eksik şeritleri <paramref name="epoch"/> ile ekler; var olanlara dokunmaz.</summary>
    public static IEnumerable<BulkWriteModel> CreateModels(MongoContext db, CellId cell, Epoch epoch)
    {
        for (int s = 0; s < db.Options.FenceStripes; s++)
        {
            yield return new BulkWriteUpdateOneModel<BsonDocument>(db.Namespace(MongoNames.CellFence), new BsonDocument("_id", Id(cell, s)),
                new BsonDocument("$setOnInsert", new BsonDocument { { "epoch", epoch.Value }, { "w", 0L } }), isUpsert: true);
        }
    }
}
