using MongoDB.Bson;
using MongoDB.Driver;
using Seyir.Core;
using Seyir.Core.Ports;

namespace Seyir.Persistence.Mongo;

/// <summary>
/// ILaneStore'un MongoDB uygulaması. <c>lane_state</c>'te lane başına bir epoch belgesi (<c>_id: {r, n, k}</c>) ve
/// <see cref="Stripes"/> fence şeridi (<c>_id: {r, n, k, s}</c>); işler <c>lane_task</c>'ta (<c>_id: {r, n, k, t}</c>).
/// </summary>
/// <remarks>
/// Fence, cell'lerdekiyle aynı gerekçeyle iki türlüdür (wiki 17 §3.6, §3.9). Ekleme yeni belge yazar: devralmadan önce
/// başlayıp sonra commit edilen bir ekleme, yeni sahibin okuma konumunun gerisine iş bırakabilirdi; bu yüzden ekleme bir
/// şeride <c>{epoch}</c> koşuluyla yazar ve devralma bütün şeritleri yazar (PostgreSQL'deki <c>FOR SHARE</c> / <c>UPDATE</c>).
/// Şerit, aynı lane'e farklı cell'lerden gelen eşzamanlı eklemelerin birbirine çarpmasını azaltır. Silme yalnızca
/// snapshot'ta görünen işlere dokunur: yazısız kira denetimi (<see cref="MongoLeaseProbe"/>'un lane karşılığı) yeterlidir
/// ve eşzamansız commit edilir. Okumalar <c>local</c> okuma düzeyindedir (eşzamansız silmeler hemen görünsün).
/// </remarks>
public sealed class MongoLaneStore(MongoContext db) : ILaneStore
{
    /// <summary>Lane başına fence şeridi sayısı.</summary>
    public const int Stripes = 8;

    private readonly IMongoCollection<BsonDocument> _state = db.Collection(MongoNames.LaneState);
    private readonly IMongoCollection<BsonDocument> _tasks = db.Collection(MongoNames.LaneTask).WithReadConcern(ReadConcern.Local);

    public async ValueTask<Epoch> AcquireAsync(LaneKey lane, CancellationToken ct) =>
        await MongoTransactions.RunAsync(db, db.DurableTxn, async (s, c) =>
        {
            var state = await _state.FindOneAndUpdateAsync(s, new BsonDocument("_id", Id(lane)), new BsonDocument("$inc", new BsonDocument("epoch", 1L)),
                new FindOneAndUpdateOptions<BsonDocument> { IsUpsert = true, ReturnDocument = ReturnDocument.After }, c);
            long epoch = state["epoch"].AsInt64;
            var models = new BulkWriteModel[Stripes];
            for (int i = 0; i < Stripes; i++)
            {
                models[i] = new BulkWriteUpdateOneModel<BsonDocument>(db.Namespace(MongoNames.LaneState), new BsonDocument("_id", StripeId(lane, i)),
                    new BsonDocument { { "$set", new BsonDocument("epoch", epoch) }, { "$setOnInsert", new BsonDocument("w", 0L) } }, isUpsert: true);
            }
            await db.Client.BulkWriteAsync(s, models, MongoFence.Ordered, c);
            return new Epoch(epoch);
        }, ct);

    public async ValueTask<bool> AppendAsync(LaneKey lane, Epoch epoch, IReadOnlyList<LaneTask> tasks, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(tasks);
        return await MongoTransactions.RunAsync(db, db.DurableTxn, async (s, c) =>
        {
            var models = new List<BulkWriteModel>(1 + tasks.Count)
            {
                new BulkWriteUpdateOneModel<BsonDocument>(db.Namespace(MongoNames.LaneState),
                    new BsonDocument { { "_id", StripeId(lane, Random.Shared.Next(Stripes)) }, { "epoch", epoch.Value } },
                    new BsonDocument("$inc", new BsonDocument("w", 1L))),
            };
            foreach (var task in tasks)
            {
                // Tekrarı zararsız: iş zaten varsa dokunulmaz (belirsiz sonuç sonrası tekrar).
                models.Add(new BulkWriteUpdateOneModel<BsonDocument>(db.Namespace(MongoNames.LaneTask), new BsonDocument("_id", TaskId(lane, task.TaskNo)),
                    new BsonDocument("$setOnInsert", new BsonDocument("p", MongoKeys.Blob(task.Payload))), isUpsert: true));
            }
            var result = await db.Client.BulkWriteAsync(s, models, MongoFence.Verbose, c);
            if (result.UpdateResults[0].MatchedCount == 0)
            {
                await s.AbortTransactionAsync(c);
                return false;
            }
            return true;
        }, ct);
    }

    public async ValueTask<IReadOnlyList<LaneTask>> ReadAsync(LaneKey lane, long afterTaskNo, int limit, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        var docs = await _tasks.Find(new BsonDocument("_id", new BsonDocument { { "$gt", TaskId(lane, afterTaskNo) }, { "$lte", TaskId(lane, BsonMaxKey.Value) } }))
            .Sort(new BsonDocument("_id", 1)).Limit(limit).ToListAsync(ct);
        return docs.Select(d => new LaneTask(d["_id"]["t"].AsInt64, MongoKeys.AsBlob(d["p"]))).ToList();
    }

    public async ValueTask<long> CountAsync(LaneKey lane, long limit, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        return await _tasks.CountDocumentsAsync(new BsonDocument("_id", AllTasks(lane)), new CountOptions { Limit = limit }, ct);
    }

    public async ValueTask<bool> CompleteAsync(LaneKey lane, Epoch epoch, IReadOnlyCollection<long> taskNos, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(taskNos);
        return await MongoTransactions.RunAsync(db, db.RelaxedTxn, async (s, c) =>
        {
            var models = new List<BulkWriteModel>(2)
            {
                // Yazısız denetim: değişmeyen $set, eşleşme snapshot'a göre.
                new BulkWriteUpdateOneModel<BsonDocument>(db.Namespace(MongoNames.LaneState),
                    new BsonDocument { { "_id", Id(lane) }, { "epoch", epoch.Value } }, new BsonDocument("$set", new BsonDocument("epoch", epoch.Value))),
            };
            if (taskNos.Count > 0)
            {
                models.Add(new BulkWriteDeleteManyModel<BsonDocument>(db.Namespace(MongoNames.LaneTask),
                    new BsonDocument("_id", new BsonDocument("$in", new BsonArray(taskNos.Select(t => TaskId(lane, t)))))));
            }
            var result = await db.Client.BulkWriteAsync(s, models, MongoFence.Verbose, c);
            if (result.UpdateResults[0].MatchedCount == 0)
            {
                await s.AbortTransactionAsync(c);
                return false;
            }
            return true;
        }, ct);
    }

    public async ValueTask<int> DeleteRealmAsync(RealmId realm, int limit, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        var range = new BsonDocument
        {
            { "$gte", new BsonDocument("r", MongoKeys.Uuid(realm.Value)) },
            { "$lte", new BsonDocument { { "r", MongoKeys.Uuid(realm.Value) }, { "n", BsonMaxKey.Value } } },
        };
        return await MongoTransactions.RunAsync(db, db.DurableTxn, async (s, c) =>
        {
            // Lane kayıtları (epoch belgesi ve şeritler) ilk çağrıda silinir: sahiplerin sonraki yazıları reddedilir.
            await _state.DeleteManyAsync(s, new BsonDocument("_id", range), cancellationToken: c);
            var ids = await db.Collection(MongoNames.LaneTask).Find(s, new BsonDocument("_id", range)).Limit(limit)
                .Project(new BsonDocument("_id", 1)).ToListAsync(c);
            if (ids.Count == 0)
            {
                return 0;
            }
            var deleted = await _tasks.DeleteManyAsync(s, new BsonDocument("_id", new BsonDocument("$in", new BsonArray(ids.Select(d => d["_id"])))),
                cancellationToken: c);
            return (int)deleted.DeletedCount;
        }, ct);
    }

    private static BsonDocument Id(LaneKey lane) => new()
    {
        { "r", MongoKeys.Uuid(lane.Realm.Value) },
        { "n", lane.Name },
        { "k", (int)lane.Kind },
    };

    private static BsonDocument StripeId(LaneKey lane, int stripe)
    {
        var id = Id(lane);
        id.Add("s", stripe);
        return id;
    }

    private static BsonDocument TaskId(LaneKey lane, BsonValue taskNo)
    {
        var id = Id(lane);
        id.Add("t", taskNo);
        return id;
    }

    private static BsonDocument TaskId(LaneKey lane, long taskNo) => TaskId(lane, (BsonValue)taskNo);

    private static BsonDocument AllTasks(LaneKey lane) => new()
    {
        { "$gte", TaskId(lane, BsonMinKey.Value) },
        { "$lte", TaskId(lane, BsonMaxKey.Value) },
    };
}
