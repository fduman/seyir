using MongoDB.Bson;
using MongoDB.Driver;
using Seyir.Core;
using Seyir.Core.Ports;

namespace Seyir.Persistence.Mongo;

/// <summary>
/// IFlowStore'un MongoDB uygulaması. Bir run tek belgedir (<c>flow_run</c>): özet alanlar, haritalar (<c>steps</c>,
/// <c>alarms</c>, <c>links</c>: anahtar → blob alt belgeleri) ve gelen kutusu (<c>inbox</c> dizisi) gömülüdür; step
/// input'ları ayrı belgelerdir (<c>flow_input</c>), step kaydı her yazıda yeniden yazılırken input'lar yazılmaz.
/// Current işaretçisi <c>flow_current</c>'tır.
/// </summary>
/// <remarks>
/// Her yazı tek transaction ve iki gidiş-dönüştür: denetimler ve bütün yazılar tek bir sıralı istemci bulk yazısında
/// (<c>bulkWrite</c>), sonra commit. Denetimler bulk'ın başındaki koşullu yazılardır: fence şeridi
/// (<see cref="MongoFence.CheckModel"/>), run'ın sürüm koşullu güncellemesi, current'ın koşullu güncellemesi ya da
/// eklenmesi. Eşleşmeyen koşul hata vermez, sonuçta eşleşme sayısı 0 olur; o zaman transaction iptal edilir ve sonuç
/// döner (PostgreSQL'deki ROLLBACK). Sonraki bir yazı hata verirse (ör. sonucu belirsiz bir yazının tekrarında run zaten
/// var) kısmi sonuç denetimlerin sonuçlarını taşır ve karar onlara göre verilir. Eşzamanlı yazılar aynı belgeye
/// (şerit, run, current) yazdıkları için WriteConflict alır ve sürücünün döngüsünde baştan yeniden denenir.
/// </remarks>
public sealed class MongoFlowStore(MongoContext db) : IFlowStore
{
    private readonly IMongoCollection<BsonDocument> _runs = db.Collection(MongoNames.FlowRun);
    private readonly IMongoCollection<BsonDocument> _current = db.Collection(MongoNames.FlowCurrent);
    private readonly IMongoCollection<BsonDocument> _inputs = db.Collection(MongoNames.FlowInput);
    private readonly IMongoCollection<BsonDocument> _nodes = db.Collection(MongoNames.JournalNode);

    public async ValueTask<CreateFlowResult> CreateAsync(CreateFlowRequest request, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(request);
        request.Validate();
        var s = request.Snapshot;
        var cell = request.Cell;

        var outcome = await MongoTransactions.RunAsync(db, db.DurableTxn, async (session, c) =>
        {
            // 0: fence, 1: current (BrandNew: yoksa ekle; ReplaceClosed: önceki kapalı run'dan taşı), 2..: journal, sonra yazılar.
            var models = new List<BulkWriteModel>(8 + request.Journal.Count + s.Tasks.Count)
            {
                MongoFence.CheckModel(db, cell, request.Epoch, MongoFence.StripeOf(db, s.Flow.Realm, s.Flow.FlowId)),
                request.Mode == FlowCreateMode.BrandNew
                    ? new BulkWriteUpdateOneModel<BsonDocument>(Ns(MongoNames.FlowCurrent), new BsonDocument("_id", FlowId(cell, s.Flow)),
                        new BsonDocument("$setOnInsert", CurrentFields(s)), isUpsert: true)
                    : MoveCurrent(cell, s, new BsonDocument { { "run", MongoKeys.Uuid(request.PreviousRunId!.Value) }, { "st", (int)FlowRunStatus.Closed } }),
            };
            int journalAt = models.Count;
            models.AddRange(request.Journal.Select(a => MongoJournalWrites.Upsert(db, a)));
            AddInsertRun(models, cell, s);

            var (result, error) = await ExecuteAsync(session, models, c);
            var decided = Decide(result, error, conditions: 2, () =>
                request.Mode == FlowCreateMode.BrandNew ? Upserted(result, 1) : Matched(result, 1), () => Matched(result, 0));
            if (decided != FlowWriteOutcome.Committed)
            {
                await session.AbortTransactionAsync(c);
                return decided;
            }
            await MongoJournalWrites.CheckInsertedAsync(db, session, request.Journal, result!, journalAt, c);
            return FlowWriteOutcome.Committed;
        }, ct);

        return outcome switch
        {
            FlowWriteOutcome.Committed => CreateFlowResult.Committed,
            FlowWriteOutcome.LeaseLost => CreateFlowResult.LeaseLost,
            // Koşul hatasında gerçek current döner (dedup ve ID politikaları için).
            _ => new CreateFlowResult(FlowWriteOutcome.ConditionFailed, await GetCurrentAsync(cell, s.Flow.Realm, s.Flow.FlowId, ct)),
        };
    }

    public async ValueTask<FlowWriteOutcome> UpdateAsync(UpdateFlowRequest request, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(request);
        request.Validate();
        var m = request.Mutation;
        var f = m.Flow;
        var cell = request.Cell;
        var resetBase = request.NewRunBase is { } b && b != f ? b : (FlowRef?)null;

        return await MongoTransactions.RunAsync(db, db.DurableTxn, async (session, c) =>
        {
            // 0: fence, 1: run (sürüm koşullu güncelleme), 2: current, 3: reset tabanı (varsa), sonra journal ve yazılar.
            var models = new List<BulkWriteModel>(8 + request.Journal.Count + m.Tasks.Count)
            {
                MongoFence.CheckModel(db, cell, request.Epoch, MongoFence.StripeOf(db, f.Realm, f.FlowId)),
                new BulkWriteUpdateOneModel<BsonDocument>(Ns(MongoNames.FlowRun),
                    new BsonDocument { { "_id", MongoIds.Run(cell, f) }, { "ver", m.ExpectedStateVersion } }, RunUpdate(m)),
                CurrentModel(request),
            };
            if (resetBase is { } rb)
            {
                // Reset'in tabanı hâlâ var: gerçek bir yazı (pin sayacı), böylece tabanı silen eşzamanlı yazıyla çarpışır ve sıralanır.
                models.Add(new BulkWriteUpdateOneModel<BsonDocument>(Ns(MongoNames.FlowRun), new BsonDocument("_id", MongoIds.Run(cell, rb)),
                    new BsonDocument("$inc", new BsonDocument("pin", 1L))));
            }
            int journalAt = models.Count;
            models.AddRange(request.Journal.Select(a => MongoJournalWrites.Upsert(db, a)));
            AddUpdateWrites(models, request);

            var (result, error) = await ExecuteAsync(session, models, c);
            var decided = Decide(result, error, conditions: journalAt, () =>
                Matched(result, 1) && Matched(result, 2) == (request.Mode == FlowUpdateMode.UpdateCurrent) && (resetBase is null || Matched(result, 3)),
                () => Matched(result, 0));
            if (decided != FlowWriteOutcome.Committed)
            {
                await session.AbortTransactionAsync(c);
                return decided;
            }
            await MongoJournalWrites.CheckInsertedAsync(db, session, request.Journal, result!, journalAt, c);
            return FlowWriteOutcome.Committed;
        }, ct);
    }

    /// <summary>
    /// Current denetimi ve yazısı. UpdateCurrent: <c>{run: bu run}</c> koşuluyla durumu ya da (continue-as-new) yeni run'ı
    /// yazar; değer değişmediyse Mongo belgeyi yazmaz (eşleşme sayılır). BypassCurrent: aynı koşulla değişmeyen bir
    /// <c>$set</c>; eşleşme olursa run current'tır ve yazı reddedilir.
    /// </summary>
    private BulkWriteUpdateOneModel<BsonDocument> CurrentModel(UpdateFlowRequest request)
    {
        var m = request.Mutation;
        var filter = new BsonDocument { { "_id", FlowId(request.Cell, m.Flow) }, { "run", MongoKeys.Uuid(m.Flow.RunId) } };
        if (request.Mode == FlowUpdateMode.BypassCurrent)
        {
            return new BulkWriteUpdateOneModel<BsonDocument>(Ns(MongoNames.FlowCurrent), filter,
                new BsonDocument("$set", new BsonDocument("run", MongoKeys.Uuid(m.Flow.RunId))));
        }
        if (request.NewRun is { } next)
        {
            return new BulkWriteUpdateOneModel<BsonDocument>(Ns(MongoNames.FlowCurrent), filter, new BsonDocument("$set", CurrentFields(next)));
        }
        return new BulkWriteUpdateOneModel<BsonDocument>(Ns(MongoNames.FlowCurrent), filter,
            new BsonDocument("$set", new BsonDocument { { "st", (int)m.Status }, { "es", m.ExecutionStatus }, { "lwv", m.LastWriteVersion } }));
    }

    /// <summary>Run belgesinin güncellemesi: özet alanlar, harita delta'ları (alan yolları) ve gelen kutusu.</summary>
    private static BsonDocument RunUpdate(FlowMutation m)
    {
        var set = new BsonDocument
        {
            { "st", (int)m.Status },
            { "es", m.ExecutionStatus },
            { "ver", m.ExpectedStateVersion + 1 },
            { "ne", m.NextEntryId },
            { "lwv", m.LastWriteVersion },
            { "info", MongoKeys.Blob(m.Info) },
        };
        var unset = new BsonDocument();
        foreach (var (k, v) in m.UpsertSteps) set["steps." + MongoKeys.Field(k)] = MongoKeys.Blob(v);
        foreach (var (k, v) in m.UpsertAlarms) set["alarms." + MongoKeys.Field(k)] = MongoKeys.Blob(v);
        foreach (var (k, v) in m.UpsertLinks) set["links." + MongoKeys.Field(k)] = MongoKeys.Blob(v);
        foreach (var (k, v) in m.UpsertNexusOperations) set["nexus." + MongoKeys.Field(k)] = MongoKeys.Blob(v);
        foreach (var (k, v) in m.UpsertCallbacks) set["callbacks." + MongoKeys.Field(k)] = MongoKeys.Blob(v);
        // Aynı yazıda hem silinen hem eklenen anahtarda ekleme kazanır (PostgreSQL'de silmeler önce uygulanır).
        foreach (long k in m.DeleteSteps) if (!m.UpsertSteps.ContainsKey(k)) unset["steps." + MongoKeys.Field(k)] = "";
        foreach (string k in m.DeleteAlarms) if (!m.UpsertAlarms.ContainsKey(k)) unset["alarms." + MongoKeys.Field(k)] = "";
        foreach (long k in m.DeleteLinks) if (!m.UpsertLinks.ContainsKey(k)) unset["links." + MongoKeys.Field(k)] = "";
        foreach (long k in m.DeleteNexusOperations) if (!m.UpsertNexusOperations.ContainsKey(k)) unset["nexus." + MongoKeys.Field(k)] = "";

        var update = new BsonDocument();
        // Gelen kutusu: ekleme $push'tur (Mongo plugin dersi: ekleme yerine geçmemeli); temizle + ekle tek $set'tir
        // (aynı alana $set ve $push birlikte yazılamaz).
        if (m.ClearInbox)
        {
            set["inbox"] = m.AppendInbox is { } first ? new BsonArray { MongoKeys.Blob(first) } : new BsonArray();
        }
        else if (m.AppendInbox is { } inbox)
        {
            update["$push"] = new BsonDocument("inbox", MongoKeys.Blob(inbox));
        }
        update["$set"] = set;
        if (unset.ElementCount > 0)
        {
            update["$unset"] = unset;
        }
        return update;
    }

    /// <summary>Run belgesi dışındaki yazılar: step input'ları, görevler ve continue-as-new'in yeni run'ı.</summary>
    private void AddUpdateWrites(List<BulkWriteModel> models, UpdateFlowRequest request)
    {
        var m = request.Mutation;
        var cell = request.Cell;
        foreach (long k in m.DeleteSteps)
        {
            if (!m.UpsertStepInputs.ContainsKey(k))
            {
                models.Add(new BulkWriteDeleteOneModel<BsonDocument>(Ns(MongoNames.FlowInput), new BsonDocument("_id", MongoIds.Input(cell, m.Flow, k))));
            }
        }
        foreach (var (k, v) in m.UpsertStepInputs)
        {
            models.Add(new BulkWriteUpdateOneModel<BsonDocument>(Ns(MongoNames.FlowInput), new BsonDocument("_id", MongoIds.Input(cell, m.Flow, k)),
                new BsonDocument("$set", new BsonDocument("d", MongoKeys.Blob(v))), isUpsert: true));
        }
        AddInsertTasks(models, cell, m.Tasks);
        if (request.NewRun is { } next)
        {
            AddInsertRun(models, cell, next);
        }
    }

    public async ValueTask<FlowRecord?> GetAsync(CellId cell, FlowRef flow, CancellationToken ct)
    {
        // Snapshot oturumu: run belgesi ve input'lar aynı anlık görüntüden okunur.
        using var session = await db.Client.StartSessionAsync(new ClientSessionOptions { Snapshot = true }, ct);
        var run = await _runs.Find(session, new BsonDocument("_id", MongoIds.Run(cell, flow))).FirstOrDefaultAsync(ct);
        if (run is null)
        {
            return null;
        }
        var inputs = await _inputs.Find(session, new BsonDocument("_id", MongoIds.InputRange(cell, flow))).ToListAsync(ct);

        var steps = new Dictionary<long, Blob>();
        var alarms = new Dictionary<string, Blob>();
        var links = new Dictionary<long, Blob>();
        var stepInputs = new Dictionary<long, Blob>(inputs.Count);
        foreach (var e in run["steps"].AsBsonDocument) steps[MongoKeys.UnfieldLong(e.Name)] = MongoKeys.AsBlob(e.Value);
        foreach (var e in run["alarms"].AsBsonDocument) alarms[MongoKeys.Unfield(e.Name)] = MongoKeys.AsBlob(e.Value);
        foreach (var e in run["links"].AsBsonDocument) links[MongoKeys.UnfieldLong(e.Name)] = MongoKeys.AsBlob(e.Value);
        var nexusOperations = new Dictionary<long, Blob>();
        // Alan ilk Nexus işlemiyle oluşur; Nexus kullanmayan run belgesinde yoktur.
        if (run.TryGetValue("nexus", out var nexus))
        {
            foreach (var e in nexus.AsBsonDocument) nexusOperations[MongoKeys.UnfieldLong(e.Name)] = MongoKeys.AsBlob(e.Value);
        }
        var callbacks = new Dictionary<long, Blob>();
        if (run.TryGetValue("callbacks", out var stored))
        {
            foreach (var e in stored.AsBsonDocument) callbacks[MongoKeys.UnfieldLong(e.Name)] = MongoKeys.AsBlob(e.Value);
        }
        foreach (var doc in inputs) stepInputs[doc["_id"]["k"].AsInt64] = MongoKeys.AsBlob(doc["d"]);
        var inbox = run["inbox"].AsBsonArray.Select(MongoKeys.AsBlob).ToList();

        var snapshot = new FlowSnapshot(flow, run["req"].AsString, (FlowRunStatus)run["st"].AsInt32, run["es"].AsInt32, Ticks(run["start"]),
            run["ver"].AsInt64, run["ne"].AsInt64, run["lwv"].AsInt64, MongoKeys.AsBlob(run["info"]), steps, alarms, links, [])
        {
            StepInputs = stepInputs,
            NexusOperations = nexusOperations,
            Callbacks = callbacks,
            JournalTreeId = MongoKeys.AsGuid(run["tree"]),
        };
        return new FlowRecord(snapshot, inbox);
    }

    public async ValueTask<IReadOnlyList<FlowRef>> FindStoredAsync(CellId cell, IReadOnlyCollection<FlowRef> flows, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(flows);
        if (flows.Count == 0)
        {
            return [];
        }
        var ids = new Dictionary<BsonValue, FlowRef>(flows.Count);
        foreach (var flow in flows)
        {
            ids[MongoIds.Run(cell, flow)] = flow;
        }
        var found = await _runs.Find(new BsonDocument("_id", new BsonDocument("$in", new BsonArray(ids.Keys))))
            .Project(new BsonDocument("_id", 1)).ToListAsync(ct);
        return found.ConvertAll(doc => ids[doc["_id"]]);
    }

    public async ValueTask<CurrentRun?> GetCurrentAsync(CellId cell, RealmId realm, string flowId, CancellationToken ct)
    {
        var doc = await _current.Find(new BsonDocument("_id", MongoIds.Flow(cell, realm, flowId))).FirstOrDefaultAsync(ct);
        return doc is null
            ? null
            : new CurrentRun(MongoKeys.AsGuid(doc["run"]), doc["req"].AsString, (FlowRunStatus)doc["st"].AsInt32, doc["es"].AsInt32,
                Ticks(doc["start"]), doc["lwv"].AsInt64);
    }

    public async ValueTask<IReadOnlyList<FlowRunSummary>> ListRunsAsync(CellId cell, FlowRef? after, int limit, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        var range = new BsonDocument
        {
            { after is not null ? "$gt" : "$gte", after is { } from ? MongoIds.Run(cell, from) : new BsonDocument("c", cell.Value) },
            { "$lt", new BsonDocument("c", cell.Value + 1) },
        };
        var docs = await _runs.Find(new BsonDocument("_id", range)).Sort(new BsonDocument("_id", 1)).Limit(limit)
            .Project(new BsonDocument { { "ver", 1 }, { "ne", 1 }, { "info", 1 } }).ToListAsync(ct);
        return docs.Select(d => new FlowRunSummary(MongoIds.AsRun(d["_id"]), d["ver"].AsInt64, d["ne"].AsInt64, MongoKeys.AsBlob(d["info"]))).ToList();
    }

    public async ValueTask<(FlowWriteOutcome Outcome, int Deleted)> DeleteRealmRunsAsync(DeleteRealmRunsRequest request, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentOutOfRangeException.ThrowIfLessThan(request.Limit, 1);
        ArgumentOutOfRangeException.ThrowIfLessThan(request.JournalNodeLimit, 1);
        var cell = request.Cell;
        return await MongoTransactions.RunAsync(db, db.DurableTxn, async (session, c) =>
        {
            if (!await FenceAsync(session, cell, request.Epoch, MongoFence.AnyStripe(db), c))
            {
                await session.AbortTransactionAsync(c);
                return (FlowWriteOutcome.LeaseLost, 0);
            }
            var runs = await _runs.Find(session, new BsonDocument("_id", MongoIds.RealmRange(cell, request.Realm))).Limit(request.Limit)
                .Project(new BsonDocument("tree", 1)).ToListAsync(c);
            if (runs.Count == 0)
            {
                await session.AbortTransactionAsync(c);
                return (FlowWriteOutcome.Committed, 0);
            }
            // Önce ağaçlar (sınırlı); sınır dolarsa run'lar sonraki çağrıya kalır, yarıda kalan iş tekrarlanabilir.
            int nodes = 0;
            foreach (var tree in runs.Select(r => MongoKeys.AsGuid(r["tree"])).Distinct())
            {
                nodes += await DeleteNodesAsync(session, cell, tree, request.JournalNodeLimit - nodes, c);
                if (nodes >= request.JournalNodeLimit)
                {
                    return (FlowWriteOutcome.Committed, nodes);
                }
            }
            var models = new List<BulkWriteModel>(runs.Count * 3);
            foreach (var run in runs)
            {
                AddDeleteRun(models, cell, MongoIds.AsRun(run["_id"]), expectedVersion: null);
            }
            await db.Client.BulkWriteAsync(session, models, MongoFence.Ordered, c);
            return (FlowWriteOutcome.Committed, runs.Count + nodes);
        }, ct);
    }

    public async ValueTask<FlowWriteOutcome> DeleteRunAsync(DeleteRunRequest request, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(request);
        var cell = request.Cell;
        return await MongoTransactions.RunAsync(db, db.DurableTxn, async (session, c) =>
        {
            // 0: fence, 1: run (sürüm koşullu silme), sonra current, input'lar ve görevler.
            var models = new List<BulkWriteModel>(4 + request.Tasks.Count)
            {
                MongoFence.CheckModel(db, cell, request.Epoch, MongoFence.StripeOf(db, request.Flow.Realm, request.Flow.FlowId)),
            };
            AddDeleteRun(models, cell, request.Flow, request.ExpectedStateVersion);
            AddInsertTasks(models, cell, request.Tasks);
            var (result, error) = await ExecuteAsync(session, models, c);
            var decided = Decide(result, error, conditions: 2, () => Deleted(result, 1), () => Matched(result, 0));
            if (decided != FlowWriteOutcome.Committed)
            {
                await session.AbortTransactionAsync(c);
            }
            return decided;
        }, ct);
    }

    public async ValueTask<int> DeleteJournalTreeAsync(CellId cell, Guid tree, int limit, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        return await MongoTransactions.RunAsync(db, db.DurableTxn, async (session, c) =>
        {
            if (await TreeInUseAsync(session, cell, tree, c))
            {
                await session.AbortTransactionAsync(c);
                return 0;
            }
            return await DeleteNodesAsync(session, cell, tree, limit, c);
        }, ct);
    }

    public async ValueTask<FlowWriteOutcome> EnqueueAsync(CellId cell, Epoch epoch, IReadOnlyList<QueuedTask> tasks, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(tasks);
        return await MongoTransactions.RunAsync(db, db.DurableTxn, async (session, c) =>
        {
            var models = new List<BulkWriteModel>(1 + tasks.Count) { MongoFence.CheckModel(db, cell, epoch, MongoFence.AnyStripe(db)) };
            AddInsertTasks(models, cell, tasks);
            var (result, error) = await ExecuteAsync(session, models, c);
            var decided = Decide(result, error, conditions: 1, () => true, () => Matched(result, 0));
            if (decided != FlowWriteOutcome.Committed)
            {
                await session.AbortTransactionAsync(c);
            }
            return decided;
        }, ct);
    }

    public async ValueTask<JournalTreeScan> ScanOrphanJournalTreesAsync(CellId cell, Guid? after, long writtenBeforeTxn, int limit, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        // Ağaçtan ağaca atlayarak tarama: sıradaki ağacın ilk düğümü (_id aralığının başı); düğümleri yalnızca kullanılmayan
        // ağaçta, eşikten yeni bir txn için sorulur.
        var orphans = new List<Guid>();
        Guid? cursor = after;
        for (int scanned = 0; scanned < limit; scanned++)
        {
            var next = await _nodes.Find(new BsonDocument("_id", MongoIds.JournalTreesAfter(cell, cursor))).Sort(new BsonDocument("_id", 1)).Limit(1)
                .Project(new BsonDocument("_id", 1)).FirstOrDefaultAsync(ct);
            if (next is null)
            {
                return new JournalTreeScan(orphans, null);
            }
            var tree = MongoIds.AsJournalTree(next["_id"].AsBsonBinaryData.Bytes);
            cursor = tree;
            if (await TreeInUseAsync(null, cell, tree, ct))
            {
                continue;
            }
            var fresh = await _nodes.Find(new BsonDocument { { "_id", MongoIds.JournalTreeRange(cell, tree) }, { "t", new BsonDocument("$gte", writtenBeforeTxn) } })
                .Limit(1).Project(new BsonDocument("_id", 1)).FirstOrDefaultAsync(ct);
            if (fresh is null)
            {
                orphans.Add(tree);
            }
        }
        return new JournalTreeScan(orphans, cursor);
    }

    // ---------------------------------------------------------------- yardımcılar

    private CollectionNamespace Ns(string name) => db.Namespace(name);

    private static BsonDocument FlowId(CellId cell, FlowRef flow) => MongoIds.Flow(cell, flow.Realm, flow.FlowId);

    private static DateTimeOffset Ticks(BsonValue value) => new(value.AsInt64, TimeSpan.Zero);

    private static BsonDocument CurrentFields(FlowSnapshot s) => new()
    {
        { "run", MongoKeys.Uuid(s.Flow.RunId) },
        { "req", s.CreateRequestId },
        { "st", (int)s.Status },
        { "es", s.ExecutionStatus },
        { "start", s.StartTime.UtcTicks },
        { "lwv", s.LastWriteVersion },
    };

    /// <summary>Current'ı yalnızca <paramref name="condition"/> tutarsa yeni run'a taşır.</summary>
    private BulkWriteUpdateOneModel<BsonDocument> MoveCurrent(CellId cell, FlowSnapshot s, BsonDocument condition)
    {
        var filter = new BsonDocument("_id", FlowId(cell, s.Flow));
        filter.AddRange(condition);
        return new BulkWriteUpdateOneModel<BsonDocument>(Ns(MongoNames.FlowCurrent), filter, new BsonDocument("$set", CurrentFields(s)));
    }

    private void AddInsertRun(List<BulkWriteModel> models, CellId cell, FlowSnapshot s)
    {
        var steps = new BsonDocument();
        var alarms = new BsonDocument();
        var links = new BsonDocument();
        foreach (var (k, v) in s.Steps) steps[MongoKeys.Field(k)] = MongoKeys.Blob(v);
        foreach (var (k, v) in s.Alarms) alarms[MongoKeys.Field(k)] = MongoKeys.Blob(v);
        foreach (var (k, v) in s.Links) links[MongoKeys.Field(k)] = MongoKeys.Blob(v);
        var run = new BsonDocument
        {
            { "_id", MongoIds.Run(cell, s.Flow) },
            { "tree", MongoKeys.Uuid(s.JournalTreeId) },
            { "req", s.CreateRequestId },
            { "st", (int)s.Status },
            { "es", s.ExecutionStatus },
            { "start", s.StartTime.UtcTicks },
            { "ver", s.StateVersion },
            { "ne", s.NextEntryId },
            { "lwv", s.LastWriteVersion },
            { "info", MongoKeys.Blob(s.Info) },
            { "steps", steps },
            { "alarms", alarms },
            { "links", links },
            { "inbox", new BsonArray() },
        };
        if (s.NexusOperations.Count > 0)
        {
            var nexus = new BsonDocument();
            foreach (var (k, v) in s.NexusOperations) nexus[MongoKeys.Field(k)] = MongoKeys.Blob(v);
            run["nexus"] = nexus;
        }
        if (s.Callbacks.Count > 0)
        {
            var callbacks = new BsonDocument();
            foreach (var (k, v) in s.Callbacks) callbacks[MongoKeys.Field(k)] = MongoKeys.Blob(v);
            run["callbacks"] = callbacks;
        }
        models.Add(new BulkWriteInsertOneModel<BsonDocument>(Ns(MongoNames.FlowRun), run));
        foreach (var (k, v) in s.StepInputs)
        {
            models.Add(new BulkWriteInsertOneModel<BsonDocument>(Ns(MongoNames.FlowInput),
                new BsonDocument { { "_id", MongoIds.Input(cell, s.Flow, k) }, { "d", MongoKeys.Blob(v) } }));
        }
        AddInsertTasks(models, cell, s.Tasks);
    }

    private void AddInsertTasks(List<BulkWriteModel> models, CellId cell, IReadOnlyList<QueuedTask> tasks)
    {
        foreach (var task in tasks)
        {
            models.Add(new BulkWriteInsertOneModel<BsonDocument>(Ns(MongoNames.CellQueue), new BsonDocument
            {
                { "_id", MongoKeys.Binary(MongoIds.Queue(cell, task.Kind, task.Key)) },
                { "p", MongoKeys.Blob(task.Payload) },
            }));
        }
    }

    /// <summary>Run belgesi (sürüm koşulu varsa onunla), run'ı gösteriyorsa current'ı ve input'ları siler. İlk model run silmesidir.</summary>
    private void AddDeleteRun(List<BulkWriteModel> models, CellId cell, FlowRef flow, long? expectedVersion)
    {
        var runFilter = new BsonDocument("_id", MongoIds.Run(cell, flow));
        if (expectedVersion is { } v)
        {
            runFilter.Add("ver", v);
        }
        models.Add(new BulkWriteDeleteOneModel<BsonDocument>(Ns(MongoNames.FlowRun), runFilter));
        models.Add(new BulkWriteDeleteOneModel<BsonDocument>(Ns(MongoNames.FlowCurrent),
            new BsonDocument { { "_id", FlowId(cell, flow) }, { "run", MongoKeys.Uuid(flow.RunId) } }));
        models.Add(new BulkWriteDeleteManyModel<BsonDocument>(Ns(MongoNames.FlowInput), new BsonDocument("_id", MongoIds.InputRange(cell, flow))));
    }

    private async Task<bool> FenceAsync(IClientSessionHandle session, CellId cell, Epoch epoch, int stripe, CancellationToken ct)
    {
        var result = await db.Client.BulkWriteAsync(session, [MongoFence.CheckModel(db, cell, epoch, stripe)], MongoFence.Verbose, ct);
        return result.UpdateResults[0].MatchedCount == 1;
    }

    private async Task<bool> TreeInUseAsync(IClientSessionHandle? session, CellId cell, Guid tree, CancellationToken ct)
    {
        var filter = new BsonDocument { { "_id.c", cell.Value }, { "tree", MongoKeys.Uuid(tree) } };
        var find = session is null ? _runs.Find(filter) : _runs.Find(session, filter);
        return await find.Limit(1).Project(new BsonDocument("_id", 1)).FirstOrDefaultAsync(ct) is not null;
    }

    /// <summary>Ağacın en fazla <paramref name="limit"/> düğümünü siler: önce kimlikler okunur, sonra <c>$in</c> ile silinir.</summary>
    private async Task<int> DeleteNodesAsync(IClientSessionHandle session, CellId cell, Guid tree, int limit, CancellationToken ct)
    {
        var ids = await _nodes.Find(session, new BsonDocument("_id", MongoIds.JournalTreeRange(cell, tree))).Limit(limit)
            .Project(new BsonDocument("_id", 1)).ToListAsync(ct);
        if (ids.Count == 0)
        {
            return 0;
        }
        var deleted = await _nodes.DeleteManyAsync(session, new BsonDocument("_id", new BsonDocument("$in", new BsonArray(ids.Select(d => d["_id"])))),
            cancellationToken: ct);
        return (int)deleted.DeletedCount;
    }

    /// <summary>
    /// Bulk yazıyı çalıştırır. Bir yazı hatası (ör. tekrar eden ekleme) kısmi sonuçla döner: sıralı bulk hatada durur,
    /// önceki modellerin (denetimlerin) sonuçları kısmi sonuçtadır. Geçici hatalar (WriteConflict) sürücünün döngüsüne yayılır.
    /// </summary>
    private async Task<(ClientBulkWriteResult? Result, ClientBulkWriteException? Error)> ExecuteAsync(
        IClientSessionHandle session, List<BulkWriteModel> models, CancellationToken ct)
    {
        try
        {
            return (await db.Client.BulkWriteAsync(session, models, MongoFence.Verbose, ct), null);
        }
        catch (ClientBulkWriteException ex) when (!MongoErrors.IsTransient(ex) && ex.WriteErrors.Count > 0 && ex.PartialResult is not null)
        {
            return (ex.PartialResult, ex);
        }
    }

    /// <summary>
    /// Denetimlerin sonucuna göre karar. Fence tutmazsa LeaseLost, başka bir denetim tutmazsa ConditionFailed. Denetimler
    /// tuttuğu halde bir yazı hata verdiyse hata gerçektir ve yayılır (transaction'ı sürücü iptal eder).
    /// </summary>
    /// <param name="conditions">Bulk'ın başındaki denetim modellerinin sayısı: hata bunlardan birindeyse sonuçları eksiktir ve hata yayılır.</param>
    private static FlowWriteOutcome Decide(ClientBulkWriteResult? result, ClientBulkWriteException? error, int conditions, Func<bool> holds, Func<bool> fenceHolds)
    {
        if (error is not null && error.WriteErrors.Keys.Min() < conditions)
        {
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Throw(error);
        }
        if (result is null)
        {
            throw new InvalidOperationException("Bulk write returned no result.");
        }
        if (!fenceHolds())
        {
            return FlowWriteOutcome.LeaseLost;
        }
        if (!holds())
        {
            return FlowWriteOutcome.ConditionFailed;
        }
        if (error is not null)
        {
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Throw(error);
        }
        return FlowWriteOutcome.Committed;
    }

    private static bool Matched(ClientBulkWriteResult? result, int index) =>
        result!.UpdateResults.TryGetValue(index, out var r) && r.MatchedCount > 0;

    private static bool Upserted(ClientBulkWriteResult? result, int index) =>
        result!.UpdateResults.TryGetValue(index, out var r) && r.UpsertedId is not null;

    private static bool Deleted(ClientBulkWriteResult? result, int index) =>
        result!.DeleteResults.TryGetValue(index, out var r) && r.DeletedCount > 0;
}
