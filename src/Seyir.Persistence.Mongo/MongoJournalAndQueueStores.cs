using MongoDB.Bson;
using MongoDB.Driver;
using Seyir.Core;
using Seyir.Core.Ports;
using Seyir.Core.Queues;

namespace Seyir.Persistence.Mongo;

/// <summary>
/// IJournalStore'un MongoDB uygulaması. Düğüm belgesi <c>{_id: cell·ağaç·dal·düğüm·~txn, t: txn, p: prev_txn, v: event_version, e: blob}</c>
/// (<see cref="MongoIds.Journal"/>). Motorun düğümleri flow yazısının transaction'ında gider (<see cref="MongoJournalWrites"/>,
/// <see cref="MongoFlowStore"/>); <see cref="AppendAsync"/> tek başına, tek belgelik bir yazıdır.
/// </summary>
public sealed class MongoJournalStore(MongoContext db) : IJournalStore
{
    private readonly IMongoCollection<BsonDocument> _nodes = db.Collection(MongoNames.JournalNode);

    public async ValueTask AppendAsync(JournalAppend append, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(append);
        bool inserted;
        try
        {
            // Journal yazısı idempotenttir: belirsiz bir sonuçtan sonra aynı düğüm tekrar yazılabilir.
            var result = await _nodes.UpdateOneAsync(MongoJournalWrites.Filter(append), MongoJournalWrites.Insert(append),
                new UpdateOptions { IsUpsert = true }, ct);
            inserted = result.UpsertedId is not null;
        }
        catch (Exception ex) when (MongoErrors.IsDuplicateKey(ex))
        {
            inserted = false; // eşzamanlı aynı ekleme: diğeri kazandı
        }
        if (!inserted)
        {
            var existing = await _nodes.Find(MongoJournalWrites.Filter(append)).FirstOrDefaultAsync(ct);
            MongoJournalWrites.ThrowIfDifferent(existing, append);
        }
    }

    public async ValueTask<JournalPage> ReadAsync(JournalRead read, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(read);
        ArgumentOutOfRangeException.ThrowIfLessThan(read.PageSize, 1);

        int limit = JournalPaging.RawLimit(read);
        var rows = await ReadRowsAsync(read, read.MinNodeId, read.ExclusiveMaxNodeId, limit, ct);
        bool full = rows.Count >= limit;
        if (JournalPaging.NeedsWholeNode(rows, read))
        {
            // Ham sayfa tek bir düğümün (çok sayıda sahipsiz) yazısıyla doldu: o düğümün tamamını oku.
            long node = rows[0].NodeId;
            var whole = await ReadRowsAsync(read, node, node + 1, 0, ct);
            var rest = await ReadRowsAsync(read, node + 1, read.ExclusiveMaxNodeId, limit, ct);
            rows = [.. whole, .. rest];
            full = rest.Count >= limit;
        }
        return JournalPaging.Page(rows, full, read);
    }

    /// <summary>Artan <c>_id</c> taraması: düğüm artan, aynı düğümde txn azalan (anahtarda txn ters çevrili). <paramref name="limit"/> 0: sınırsız.</summary>
    private async ValueTask<List<JournalRow>> ReadRowsAsync(JournalRead read, long from, long to, int limit, CancellationToken ct)
    {
        var filter = new BsonDocument("_id", new BsonDocument
        {
            { "$gte", MongoKeys.Binary(MongoIds.JournalNodeStart(read.Cell, read.TreeId, read.BranchId, from)) },
            { "$lt", MongoKeys.Binary(MongoIds.JournalNodeStart(read.Cell, read.TreeId, read.BranchId, to)) },
        });
        var docs = await _nodes.Find(filter).Sort(new BsonDocument("_id", 1)).Limit(limit).ToListAsync(ct);
        var rows = new List<JournalRow>(docs.Count);
        foreach (var doc in docs)
        {
            var (node, txn) = MongoIds.AsJournalKey(doc["_id"].AsBsonBinaryData.Bytes);
            rows.Add(new JournalRow(node, txn, doc["p"].AsInt64, MongoKeys.AsBlob(doc["e"])));
        }
        return rows;
    }
}

/// <summary>
/// Journal düğümü yazısının ortak parçaları. Ekleme <c>$setOnInsert</c>'li upsert'tür: düğüm zaten varsa hiçbir şey
/// yazılmaz (PostgreSQL'deki <c>ON CONFLICT DO NOTHING</c>) ve içerik karşılaştırılır; aynıysa tekrar, farklıysa
/// <see cref="JournalConflictException"/>.
/// </summary>
internal static class MongoJournalWrites
{
    public static BsonDocument Filter(JournalAppend append) =>
        new("_id", MongoKeys.Binary(MongoIds.Journal(append.Cell, append.TreeId, append.BranchId, append.NodeId, append.TxnId)));

    public static BsonDocument Insert(JournalAppend append) =>
        new("$setOnInsert", new BsonDocument
        {
            { "t", append.TxnId },
            { "p", append.PrevTxnId },
            { "v", append.EventVersion },
            { "e", MongoKeys.Blob(append.Events) },
        });

    public static BulkWriteUpdateOneModel<BsonDocument> Upsert(MongoContext db, JournalAppend append) =>
        new(db.Namespace(MongoNames.JournalNode), Filter(append), Insert(append), isUpsert: true);

    /// <summary>
    /// Flow yazısının bulk sonucundan sonra: eklenmeyen (zaten var olan) düğümleri aynı transaction'da okur ve karşılaştırır.
    /// <paramref name="firstIndex"/>: ilk düğüm modelinin bulk içindeki sırası.
    /// </summary>
    public static async ValueTask CheckInsertedAsync(MongoContext db, IClientSessionHandle session, IReadOnlyList<JournalAppend> appends,
        ClientBulkWriteResult result, int firstIndex, CancellationToken ct)
    {
        for (int i = 0; i < appends.Count; i++)
        {
            if (result.UpdateResults.TryGetValue(firstIndex + i, out var r) && r.UpsertedId is null)
            {
                var a = appends[i];
                var existing = await db.Collection(MongoNames.JournalNode).Find(session, Filter(a)).FirstOrDefaultAsync(ct);
                ThrowIfDifferent(existing, a);
            }
        }
    }

    public static void ThrowIfDifferent(BsonDocument? existing, JournalAppend append)
    {
        if (existing is null || existing["p"].AsInt64 != append.PrevTxnId ||
            !existing["e"]["d"].AsBsonBinaryData.Bytes.AsSpan().SequenceEqual(append.Events.Data.Span))
        {
            throw new JournalConflictException($"Journal node {append.NodeId}/{append.TxnId} already exists with different content.");
        }
    }
}

/// <summary>
/// ICellQueueStore'un MongoDB uygulaması. Görev belgesi <c>{_id: cell·tür·fire_at·task_no, p: blob}</c> (<see cref="MongoIds.Queue"/>):
/// PostgreSQL'deki <c>(fire_at, task_no)</c> satır karşılaştırması tek bir <c>_id</c> aralığıdır. Okumalar <c>local</c>
/// okuma düzeyiyle yapılır: eşzamansız commit edilen silmeler (aşağıda) çoğunluk anlık görüntüsüne journal yazılınca
/// girer, okuyucu silinmiş görevleri yeniden görmesin (PostgreSQL'de de commit edilen yazı hemen görünür).
/// Aralık silme ve park eşzamansız commit edilir (<see cref="MongoContext.RelaxedTxn"/>): kayıpları yalnızca işlenmiş
/// görevlerin yeniden görünmesidir.
/// </summary>
/// <remarks>
/// Fence burada kira belgesinin snapshot'tan okunmasıdır (değişmeyen bir <c>$set</c> ile, yazı ve oplog kaydı olmadan),
/// şeride yazı değil: silme ve park yalnızca transaction'ın snapshot'ında görünen görevlere dokunur. Snapshot yeni
/// sahibin yazdığı bir görevi içeriyorsa, ondan önce commit edilen kira değişimini de içerir ve epoch tutmaz. Snapshot
/// kira değişiminden eskiyse yeni sahibin görevlerini görmez; sonuç, silmenin kira değişiminden önce çalışmasıyla aynıdır.
/// </remarks>
public sealed class MongoCellQueueStore(MongoContext db) : ICellQueueStore
{
    private readonly IMongoCollection<BsonDocument> _queue = db.Collection(MongoNames.CellQueue).WithReadConcern(ReadConcern.Local);

    public async ValueTask<QueuePage> ReadAsync(CellId cell, CellQueueKind kind, QueueKey inclusiveMin, QueueKey exclusiveMax, int batchSize, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(batchSize, 1);
        var docs = await _queue.Find(Range(cell, kind, inclusiveMin, exclusiveMax)).Sort(new BsonDocument("_id", 1)).Limit(batchSize + 1).ToListAsync(ct);
        var tasks = new List<QueuedTask>(Math.Min(docs.Count, batchSize));
        QueueKey? next = null;
        foreach (var doc in docs)
        {
            var key = MongoIds.AsQueueKey(doc["_id"].AsBsonBinaryData.Bytes);
            if (tasks.Count == batchSize)
            {
                next = key;
                break;
            }
            tasks.Add(new QueuedTask(kind, key, MongoKeys.AsBlob(doc["p"])));
        }
        return new QueuePage(tasks, next);
    }

    public async ValueTask<bool> RangeCompleteAsync(CellId cell, Epoch epoch, CellQueueKind kind, QueueKey inclusiveMin, QueueKey exclusiveMax, CancellationToken ct)
    {
        QueueRange.Validate(inclusiveMin, exclusiveMax);
        return await MongoTransactions.RunAsync(db, db.RelaxedTxn, async (s, c) =>
        {
            BulkWriteModel[] models =
            [
                MongoLeaseProbe.Model(db, cell, epoch),
                new BulkWriteDeleteManyModel<BsonDocument>(db.Namespace(MongoNames.CellQueue), Range(cell, kind, inclusiveMin, exclusiveMax)),
            ];
            var result = await db.Client.BulkWriteAsync(s, models, MongoFence.Verbose, c);
            if (result.UpdateResults[0].MatchedCount == 0)
            {
                await s.AbortTransactionAsync(c);
                return false;
            }
            return true;
        }, ct);
    }

    public async ValueTask<bool> ParkAsync(CellId cell, Epoch epoch, CellQueueKind kind, QueueKey key, CancellationToken ct)
    {
        var id = MongoKeys.Binary(MongoIds.Queue(cell, kind, key));
        var parkedId = MongoKeys.Binary(MongoIds.Queue(cell, ParkedQueueKind.Of(kind), key));
        return await MongoTransactions.RunAsync(db, db.RelaxedTxn, async (s, c) =>
        {
            var task = await db.Collection(MongoNames.CellQueue).Find(s, new BsonDocument("_id", id)).FirstOrDefaultAsync(c);
            var models = new List<BulkWriteModel>(3) { MongoLeaseProbe.Model(db, cell, epoch) };
            if (task is not null)
            {
                // Taşıma: park kopyası yoksa eklenir, asıl görev silinir. Görev yoksa (zaten park edildi) yalnızca fence.
                models.Add(new BulkWriteUpdateOneModel<BsonDocument>(db.Namespace(MongoNames.CellQueue), new BsonDocument("_id", parkedId),
                    new BsonDocument("$setOnInsert", new BsonDocument("p", task["p"])), isUpsert: true));
                models.Add(new BulkWriteDeleteOneModel<BsonDocument>(db.Namespace(MongoNames.CellQueue), new BsonDocument("_id", id)));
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

    private static BsonDocument Range(CellId cell, CellQueueKind kind, QueueKey min, QueueKey max) =>
        new("_id", new BsonDocument
        {
            { "$gte", MongoKeys.Binary(MongoIds.Queue(cell, kind, min)) },
            { "$lt", MongoKeys.Binary(MongoIds.Queue(cell, kind, max)) },
        });
}

/// <summary>
/// Yazısız kira denetimi: kira belgesini <c>{_id: cell, epoch}</c> filtresiyle değişmeyen bir <c>$set</c> ile eşleştirir.
/// Eşleşme sayısı transaction'ın snapshot'ına göredir; belge değişmediği için yazı, oplog kaydı ve WriteConflict yoktur.
/// Yalnızca snapshot'ta görünen belgelere dokunan yazılar için yeterlidir (bkz. <see cref="MongoCellQueueStore"/>);
/// yeni belge yazan flow yazıları şeride yazar (<see cref="MongoFence"/>).
/// </summary>
internal static class MongoLeaseProbe
{
    public static BulkWriteUpdateOneModel<BsonDocument> Model(MongoContext db, CellId cell, Epoch epoch) =>
        new(db.Namespace(MongoNames.CellLease),
            new BsonDocument { { "_id", cell.Value }, { "epoch", epoch.Value } },
            new BsonDocument("$set", new BsonDocument("epoch", epoch.Value)));
}
