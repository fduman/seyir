using MongoDB.Bson;
using MongoDB.Driver;
using Seyir.Core;
using Seyir.Core.Ports;

namespace Seyir.Persistence.Mongo;

/// <summary>
/// ILaneStore'un MongoDB uygulaması. <c>lane_state</c>'te lane başına bir epoch belgesi (<c>_id: {r, n, k}</c>) ve
/// <see cref="Stripes"/> fence şeridi (<c>_id: {r, n, k, s}</c>); işler <c>lane_task</c>'ta, <c>_id</c> sırası okuma sırası
/// olacak biçimde (<see cref="TaskId(LaneKey, LaneTaskId)"/>).
/// </summary>
/// <remarks>
/// <para>
/// Üç <c>_id</c> biçimi vardır. Belge karşılaştırması aynı türdeki (sayı) değerlerde önce alan adına baktığından
/// (<c>q</c> &lt; <c>t</c> &lt; <c>u</c>) biçimler sırayla dizilir:
/// <c>{r, n, k, q: seviye, a: pass, t: no}</c> (seviye 1–2), <c>{r, n, k, t: no}</c> (varsayılan seviye 3, pass 0) ve
/// <c>{r, n, k, u: seviye, a: pass, t: no}</c> (seviye 3 pass'li, seviye 4–5).
/// </para>
/// <para>
/// Ortadaki biçim öncelikten önceki biçimdir: öncelik ve fairness kullanılmayan bir lane'in işleri eski biçimde kalır,
/// taşıma gerekmez. Kademeli yükseltmede eski sürüm düğümler yalnızca bu biçimi doğru okur; lane öbür biçimleri ancak
/// küme biçim düzeyi <c>RecordFormats.LanePriority</c> gelince (bütün düğümler yeni sürüm) yazar. Aralık sınırları
/// <c>MinKey</c>/<c>MaxKey</c> değil sayıdır: o değerler türleri farklı olduğundan alan adından önce karşılaştırılır ve
/// biçimleri karıştırırdı.
/// </para>
/// </remarks>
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

    public async ValueTask<Epoch> AcquireAsync(LaneKey lane, CancellationToken ct)
    {
        return await MongoTransactions.RunAsync(db, db.DurableTxn, async (s, c) =>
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
    }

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
                models.Add(new BulkWriteUpdateOneModel<BsonDocument>(db.Namespace(MongoNames.LaneTask), new BsonDocument("_id", TaskId(lane, task.Id)),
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

    public async ValueTask<IReadOnlyList<LaneTask>> ReadAsync(LaneKey lane, short subqueue, LaneCursor after, int limit, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        var docs = await _tasks.Find(new BsonDocument("_id", new BsonDocument
            {
                { "$gt", CursorId(lane, subqueue, after) }, { "$lt", LaneEnd(lane) },
            }))
            .Sort(new BsonDocument("_id", 1)).Limit(limit).ToListAsync(ct);
        return docs.Select(d =>
        {
            var id = d["_id"].AsBsonDocument;
            return new LaneTask(id["t"].AsInt64, MongoKeys.AsBlob(d["p"]), LevelOf(id), id.TryGetValue("a", out var pass) ? pass.AsInt64 : 0);
        }).ToList();
    }

    public async ValueTask<IReadOnlyDictionary<short, long>> CountBySubqueueAsync(LaneKey lane, long limit, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        var groups = await _tasks.Aggregate()
            .Match(new BsonDocument("_id", AllTasks(lane)))
            .Sort(new BsonDocument("_id", 1)) // sınır öncelik sırasıyla: düşük seviyeler kırpılır (SQL store'larla aynı)
            .Limit(limit)
            .Group(new BsonDocument
            {
                // Seviye q'da ya da u'da; ikisi de yoksa varsayılan seviye (pass'siz biçim).
                { "_id", new BsonDocument("$ifNull", new BsonArray { "$_id.q", "$_id.u", (int)LaneSubqueues.Default }) },
                { "n", new BsonDocument("$sum", 1L) },
            })
            .ToListAsync(ct);
        return groups.ToDictionary(g => (short)g["_id"].ToInt32(), g => g["n"].ToInt64());
    }

    public async ValueTask<long> MaxPassAsync(LaneKey lane, short subqueue, CancellationToken ct)
    {
        // Seviyenin pass'li biçimdeki aralığının sonundan tek belge ({.., f: seviye} < {.., f: seviye, a, t} < {.., f: seviye + 1}).
        // Varsayılan seviyenin pass'siz biçimindeki işlerin pass'i 0'dır.
        string field = subqueue < LaneSubqueues.Default ? "q" : "u";
        var last = await _tasks.Find(new BsonDocument("_id", new BsonDocument
            {
                { "$gt", LevelBound(lane, field, subqueue) }, { "$lt", LevelBound(lane, field, subqueue + 1) },
            }))
            .Sort(new BsonDocument("_id", -1)).Limit(1).FirstOrDefaultAsync(ct);
        return last is null ? 0 : last["_id"]["a"].AsInt64;
    }

    public async ValueTask<long> CountAsync(LaneKey lane, long limit, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        return await _tasks.CountDocumentsAsync(new BsonDocument("_id", AllTasks(lane)), new CountOptions { Limit = limit }, ct);
    }

    public async ValueTask<bool> CompleteAsync(LaneKey lane, Epoch epoch, IReadOnlyCollection<LaneTaskId> tasks, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(tasks);
        return await MongoTransactions.RunAsync(db, db.RelaxedTxn, async (s, c) =>
        {
            var models = new List<BulkWriteModel>(2)
            {
                // Yazısız denetim: değişmeyen $set, eşleşme snapshot'a göre.
                new BulkWriteUpdateOneModel<BsonDocument>(db.Namespace(MongoNames.LaneState),
                    new BsonDocument { { "_id", Id(lane) }, { "epoch", epoch.Value } }, new BsonDocument("$set", new BsonDocument("epoch", epoch.Value))),
            };
            if (tasks.Count > 0)
            {
                models.Add(new BulkWriteDeleteManyModel<BsonDocument>(db.Namespace(MongoNames.LaneTask),
                    new BsonDocument("_id", new BsonDocument("$in", new BsonArray(tasks.Select(t => TaskId(lane, t)))))));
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

    /// <summary>
    /// İşin <c>_id</c>'si: seviye 1–2 <c>{q, a, t}</c>, varsayılan seviyede pass 0 <c>{t}</c> (öncelikten önceki biçim),
    /// diğerleri <c>{u, a, t}</c>. Bu üç biçim seviye ve pass sırasıyla dizilir.
    /// </summary>
    private static BsonDocument TaskId(LaneKey lane, LaneTaskId task)
    {
        var id = Id(lane);
        if (task.Subqueue == LaneSubqueues.Default && task.Pass == 0)
        {
            id.Add("t", task.TaskNo);
            return id;
        }
        id.Add(task.Subqueue < LaneSubqueues.Default ? "q" : "u", (int)task.Subqueue);
        id.Add("a", task.Pass);
        id.Add("t", task.TaskNo);
        return id;
    }

    /// <summary>
    /// Okuma konumunun <c>_id</c>'si. Varsayılan seviyenin başı (pass &lt; 0) pass'siz biçimin başıdır: pass'li biçime
    /// çevrilseydi pass 0'lı işler konumun gerisinde kalırdı.
    /// </summary>
    private static BsonDocument CursorId(LaneKey lane, short subqueue, LaneCursor after) =>
        subqueue == LaneSubqueues.Default && after.Pass < 0
            ? TaskId(lane, new LaneTaskId(subqueue, 0, long.MinValue))
            : TaskId(lane, new LaneTaskId(subqueue, after.Pass, after.TaskNo));

    private static short LevelOf(BsonDocument id) =>
        id.TryGetValue("q", out var q) ? (short)q.AsInt32 : id.TryGetValue("u", out var u) ? (short)u.AsInt32 : LaneSubqueues.Default;

    /// <summary>Seviyenin pass'li biçimdeki aralığının sınırı: <c>{r, n, k, field: seviye}</c> (daha kısa belge önce gelir).</summary>
    private static BsonDocument LevelBound(LaneKey lane, string field, int subqueue)
    {
        var id = Id(lane);
        id.Add(field, subqueue);
        return id;
    }

    /// <summary>Lane'in bütün işlerinden küçük (<c>{r, n, k}</c>) ve büyük (son seviyenin ötesi) sınırlar.</summary>
    private static BsonDocument LaneEnd(LaneKey lane) => LevelBound(lane, "u", LaneSubqueues.Levels + 1);

    private static BsonDocument AllTasks(LaneKey lane) => new()
    {
        { "$gt", Id(lane) },
        { "$lt", LaneEnd(lane) },
    };
}
