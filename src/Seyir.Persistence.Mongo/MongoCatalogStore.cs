using MongoDB.Bson;
using MongoDB.Driver;
using Seyir.Core;
using Seyir.Core.Ports;
using Seyir.Core.Realms;
using Seyir.Core.Visibility;

namespace Seyir.Persistence.Mongo;

/// <summary>
/// ICatalogStore'un MongoDB uygulaması (Temporal: visibility store). Görünürlük belgesi <c>_id: {r, u}</c>; run alanları
/// PostgreSQL sütun adlarıyla, zamanlar UTC tick; search attribute'lar JSON'dan çözülmüş alt belge <c>sa</c> (boş değerler
/// yazılmaz), Text attribute'larının kelimeleri <c>tok</c>. Sıralama Temporal SQL'inki: <c>ck</c> (kapanış anahtarı:
/// kapanış zamanı, çalışan run'da <see cref="long.MaxValue"/>) azalan, başlangıç azalan, run kimliği azalan.
/// </summary>
public sealed class MongoCatalogStore(MongoContext db) : ICatalogStore
{
    private readonly IMongoCollection<BsonDocument> _visibility = db.Collection(MongoNames.Visibility);
    private readonly IMongoCollection<BsonDocument> _aliases = db.Collection(MongoNames.SearchAttributes);
    private readonly IMongoCollection<BsonDocument> _scrubs = db.Collection(MongoNames.SearchAttributeScrub);
    private readonly IMongoCollection<BsonDocument> _namespaces = db.Collection(MongoNames.Namespaces);
    private readonly IMongoCollection<BsonDocument> _purges = db.Collection(MongoNames.NamespacePurge);

    private static readonly BsonDocument Order = new() { { "ck", -1 }, { "start_time", -1 }, { "_id.u", -1 } };

    public async ValueTask UpsertAsync(CatalogEntry entry, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(entry);
        var (filter, update) = Upsert(entry);
        await _visibility.UpdateOneAsync(filter, update, new UpdateOptions { IsUpsert = true }, ct);
    }

    /// <summary>Tek transaction'da istemci düzeyi bulk yazısı: tek commit, hata verirse hiçbiri yazılmaz.</summary>
    public async ValueTask UpsertManyAsync(IReadOnlyList<CatalogEntry> entries, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(entries);
        if (entries.Count == 0)
        {
            return;
        }
        var models = entries.Select(e =>
        {
            var (filter, update) = Upsert(e);
            return (BulkWriteModel)new BulkWriteUpdateOneModel<BsonDocument>(db.Namespace(MongoNames.Visibility), filter, update, isUpsert: true);
        }).ToList();
        await MongoTransactions.RunAsync(db, db.DurableTxn, async (s, c) =>
        {
            await db.Client.BulkWriteAsync(s, models, MongoFence.Ordered, c);
            return true;
        }, ct);
    }

    /// <summary>
    /// Sürüm korumalı upsert, hatasız: boru hattı belgeyi yalnızca kayıttaki sürüm yeninin sürümünden büyük değilse
    /// değiştirir (<c>$replaceWith</c> + <c>$cond</c>; belge yoksa <c>$ver</c> eksiktir ve koşul yeni belgeyi seçer). Yeni
    /// belge <c>$literal</c>'dir (<c>$</c> ile başlayan değerler alan yolu sanılmasın). Bu yüzden eski bir sürüm yinelenen
    /// anahtar hatası vermez ve toplu yazının transaction'ını iptal etmez.
    /// </summary>
    private static (BsonDocument Filter, UpdateDefinition<BsonDocument> Update) Upsert(CatalogEntry e)
    {
        var id = Id(e.Realm, e.RunId);
        var doc = new BsonDocument
        {
            { "_id", id },
            { "ver", e.Version },
            { "workflow_id", e.FlowId },
            { "workflow_type_name", e.WorkflowType },
            { "task_queue", e.TaskQueue },
            { "status", e.Status },
            { "start_time", e.StartTime.UtcTicks },
            { "execution_time", e.ExecutionTime.UtcTicks },
            { "ck", e.CloseTime?.UtcTicks ?? long.MaxValue },
            { "root_workflow_id", e.RootFlowId },
            { "root_run_id", e.RootRunId },
            { "info", MongoKeys.Blob(e.Info) },
        };
        AddIfSet(doc, "close_time", e.CloseTime?.UtcTicks);
        AddIfSet(doc, "history_length", e.HistoryLength);
        AddIfSet(doc, "history_size_bytes", e.HistorySizeBytes);
        AddIfSet(doc, "execution_duration", e.ExecutionDurationNanos);
        AddIfSet(doc, "state_transition_count", e.StateTransitionCount);
        if (e.ParentFlowId is { } parent) doc["parent_workflow_id"] = parent;
        if (e.ParentRunId is { } parentRun) doc["parent_run_id"] = parentRun;
        if (SearchAttributes(e.SearchAttributes) is { } sa)
        {
            doc["sa"] = sa;
            var tokens = new BsonDocument();
            foreach (var element in sa)
            {
                if (element.Value.IsString && VisibilityQueries.PreallocatedColumns.TryGetValue(element.Name, out var column) && column.Type == CatalogValueType.Text)
                {
                    tokens[element.Name] = new BsonArray(MongoCatalogFilter.Words(element.Value.AsString).Distinct(StringComparer.Ordinal));
                }
            }
            if (tokens.ElementCount > 0)
            {
                doc["tok"] = tokens;
            }
        }
        var pipeline = new BsonDocumentStagePipelineDefinition<BsonDocument, BsonDocument>(
        [
            new BsonDocument("$replaceWith", new BsonDocument("$cond", new BsonArray
            {
                new BsonDocument("$gt", new BsonArray { "$ver", e.Version }),
                "$$ROOT",
                new BsonDocument("$literal", doc),
            })),
        ]);
        return (new BsonDocument("_id", id), new PipelineUpdateDefinition<BsonDocument>(pipeline));
    }

    private static void AddIfSet(BsonDocument doc, string name, long? value)
    {
        if (value is { } v)
        {
            doc[name] = v;
        }
    }

    /// <summary>JSON nesnesi → alt belge; boş (null) değerler yazılmaz (PostgreSQL'de <c>-&gt;&gt;</c> NULL verir).</summary>
    private static BsonDocument? SearchAttributes(string? json)
    {
        if (string.IsNullOrEmpty(json))
        {
            return null;
        }
        var parsed = BsonDocument.Parse(json);
        var sa = new BsonDocument();
        foreach (var element in parsed)
        {
            if (!element.Value.IsBsonNull)
            {
                sa.Add(element.Name, element.Value);
            }
        }
        return sa.ElementCount == 0 ? null : sa;
    }

    public async ValueTask<CatalogPage> ListAsync(CatalogListRequest request, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentOutOfRangeException.ThrowIfLessThan(request.PageSize, 1);
        var docs = await _visibility.Find(ListFilter(request)).Sort(Order).Limit(request.PageSize + 1)
            .Project(new BsonDocument { { "ck", 1 }, { "start_time", 1 }, { "info", 1 } }).ToListAsync(ct);
        var executions = new List<Blob>(Math.Min(docs.Count, request.PageSize));
        CatalogCursor? last = null;
        foreach (var doc in docs.Take(request.PageSize))
        {
            long ck = doc["ck"].AsInt64;
            last = new CatalogCursor(ck == long.MaxValue ? null : new DateTimeOffset(ck, TimeSpan.Zero),
                new DateTimeOffset(doc["start_time"].AsInt64, TimeSpan.Zero), MongoKeys.AsGuid(doc["_id"]["u"]));
            executions.Add(MongoKeys.AsBlob(doc["info"]));
        }
        return new CatalogPage(executions, docs.Count > request.PageSize ? last : null);
    }

    /// <summary>Liste sorgusunun filtresi (testler aynı filtreyi explain ile inceler).</summary>
    internal static BsonDocument ListFilter(CatalogListRequest request)
    {
        var and = new BsonArray { new BsonDocument("_id.r", MongoKeys.Uuid(request.Realm.Value)) };
        if (request.Filter is { } filter)
        {
            and.Add(MongoCatalogFilter.True(filter));
        }
        if (request.After is { } cursor)
        {
            // (ck, start, run) < imleç, hepsi azalan sırada: indeks sırasıyla aranır.
            long ck = cursor.CloseTime?.UtcTicks ?? long.MaxValue;
            long start = cursor.StartTime.UtcTicks;
            var run = MongoKeys.Uuid(cursor.RunId);
            and.Add(new BsonDocument("$or", new BsonArray
            {
                new BsonDocument("ck", new BsonDocument("$lt", ck)),
                new BsonDocument { { "ck", ck }, { "start_time", new BsonDocument("$lt", start) } },
                new BsonDocument { { "ck", ck }, { "start_time", start }, { "_id.u", new BsonDocument("$lt", run) } },
            }));
        }
        return new BsonDocument("$and", and);
    }

    public async ValueTask<CatalogCount> CountAsync(CatalogCountRequest request, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(request);
        var match = new BsonDocument("_id.r", MongoKeys.Uuid(request.Realm.Value));
        if (request.Filter is { } filter)
        {
            match = new BsonDocument("$and", new BsonArray { match, MongoCatalogFilter.True(filter) });
        }
        if (request.GroupBy is not { } group)
        {
            return new CatalogCount(await _visibility.CountDocumentsAsync(match, cancellationToken: ct), []);
        }
        var pipeline = new BsonDocument[]
        {
            new("$match", match),
            new("$group", new BsonDocument { { "_id", "$" + MongoCatalogFilter.Field(group) }, { "n", new BsonDocument("$sum", 1L) } }),
            new("$sort", new BsonDocument("_id", 1)),
        };
        var rows = await (await _visibility.AggregateAsync<BsonDocument>(pipeline, cancellationToken: ct)).ToListAsync(ct);
        // PostgreSQL'deki ORDER BY gibi boş grup sonda.
        var groups = rows.Where(r => !r["_id"].IsBsonNull).Concat(rows.Where(r => r["_id"].IsBsonNull))
            .Select(r => new CatalogGroup(GroupValue(group, r["_id"]), r["n"].ToInt64())).ToList();
        return new CatalogCount(groups.Sum(g => g.Count), groups);
    }

    private static object? GroupValue(CatalogColumn column, BsonValue value) => value switch
    {
        BsonNull => null,
        BsonInt32 i => (long)i.Value,
        BsonInt64 l when column.System && column.Type == CatalogValueType.Datetime => new DateTimeOffset(l.Value, TimeSpan.Zero),
        BsonInt64 l => l.Value,
        BsonDouble d => d.Value,
        BsonBoolean b => b.Value,
        BsonString s => s.Value,
        BsonBinaryData bin when bin.SubType == BsonBinarySubType.UuidStandard => MongoKeys.AsGuid(bin),
        _ => value.ToString(),
    };

    // ---------------------------------------------------------------- search attribute takma adları

    public async ValueTask<IReadOnlyList<SearchAttributeAlias>> ListSearchAttributesAsync(RealmId realm, CancellationToken ct)
    {
        var docs = await _aliases.Find(new BsonDocument("_id", RealmRange(realm, "n"))).Sort(new BsonDocument("_id", 1)).ToListAsync(ct);
        return docs.Select(d => new SearchAttributeAlias(d["_id"]["n"].AsString, d["col"].AsString, (CatalogValueType)d["type"].AsInt32)).ToList();
    }

    public async ValueTask<bool> AddSearchAttributesAsync(RealmId realm, IReadOnlyList<SearchAttributeAlias> aliases, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(aliases);
        return await MongoTransactions.RunAsync(db, db.DurableTxn, async (s, c) =>
        {
            var models = new List<BulkWriteModel>(aliases.Count * 2);
            foreach (var alias in aliases)
            {
                // Ad (_id) ya da sütun (benzersiz indeks) çakışması yinelenen anahtar hatasıdır: hepsi geri alınır.
                models.Add(new BulkWriteInsertOneModel<BsonDocument>(db.Namespace(MongoNames.SearchAttributes), new BsonDocument
                {
                    { "_id", new BsonDocument { { "r", MongoKeys.Uuid(realm.Value) }, { "n", alias.Name } } },
                    { "col", alias.Column },
                    { "type", (int)alias.Type },
                }));
                models.Add(new BulkWriteDeleteOneModel<BsonDocument>(db.Namespace(MongoNames.SearchAttributeScrub),
                    new BsonDocument("_id", ScrubId(realm, alias.Column))));
            }
            try
            {
                await db.Client.BulkWriteAsync(s, models, MongoFence.Ordered, c);
                return true;
            }
            catch (Exception ex) when (MongoErrors.IsDuplicateKey(ex))
            {
                await s.AbortTransactionAsync(c);
                return false;
            }
        }, ct);
    }

    public async ValueTask RemoveSearchAttributesAsync(RealmId realm, IReadOnlyCollection<string> names, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(names);
        if (names.Count == 0)
        {
            return;
        }
        await MongoTransactions.RunAsync(db, db.DurableTxn, async (s, c) =>
        {
            var ids = new BsonArray(names.Select(n => new BsonDocument { { "r", MongoKeys.Uuid(realm.Value) }, { "n", n } }));
            var removed = await _aliases.Find(s, new BsonDocument("_id", new BsonDocument("$in", ids))).ToListAsync(c);
            if (removed.Count == 0)
            {
                return true;
            }
            var models = new List<BulkWriteModel>(removed.Count * 2);
            foreach (var alias in removed)
            {
                models.Add(new BulkWriteDeleteOneModel<BsonDocument>(db.Namespace(MongoNames.SearchAttributes), new BsonDocument("_id", alias["_id"])));
                // Sütun temizlenecek diye işaretlenir; işaret zamanı sunucu saatiyle ($$NOW).
                models.Add(new BulkWriteUpdateOneModel<BsonDocument>(db.Namespace(MongoNames.SearchAttributeScrub),
                    new BsonDocument("_id", ScrubId(realm, alias["col"].AsString)),
                    new PipelineUpdateDefinition<BsonDocument>(new BsonDocumentStagePipelineDefinition<BsonDocument, BsonDocument>(
                    [
                        new BsonDocument("$set", new BsonDocument
                        {
                            { "name", new BsonDocument("$literal", alias["_id"]["n"]) },
                            { "type", alias["type"] },
                            { "at", "$$NOW" },
                        }),
                    ])), isUpsert: true));
            }
            await db.Client.BulkWriteAsync(s, models, MongoFence.Ordered, c);
            return true;
        }, ct);
    }

    public async ValueTask<IReadOnlyList<SearchAttributeScrub>> ListSearchAttributeScrubsAsync(CancellationToken ct)
    {
        var docs = await _scrubs.Find(new BsonDocument()).Sort(new BsonDocument("at", 1)).ToListAsync(ct);
        return docs.Select(d => new SearchAttributeScrub(new RealmId(MongoKeys.AsGuid(d["_id"]["r"])), d["_id"]["col"].AsString, d["name"].AsString,
            (CatalogValueType)d["type"].AsInt32, new DateTimeOffset(d["at"].ToUniversalTime()))).ToList();
    }

    public async ValueTask<int> ScrubSearchAttributeColumnAsync(RealmId realm, string column, int limit, TimeSpan settle, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        if (!VisibilityQueries.PreallocatedColumns.TryGetValue(column, out var preallocated))
        {
            throw new ArgumentException($"Unknown search attribute column '{column}'.", nameof(column));
        }
        var markId = new BsonDocument("_id", ScrubId(realm, column));
        return await MongoTransactions.RunAsync(db, db.DurableTxn, async (s, c) =>
        {
            // İşarete yazılır: aynı attribute'un eşzamanlı yeniden eklenmesi (işareti siler) bu partiyle çarpışır ve sıralanır.
            var touched = await _scrubs.UpdateOneAsync(s, markId, new BsonDocument("$inc", new BsonDocument("n", 1L)), cancellationToken: c);
            if (touched.MatchedCount == 0)
            {
                await s.AbortTransactionAsync(c);
                return 0; // işaret yok: temizlenmiş ya da aynı attribute yeniden eklenmiş
            }
            var settledFilter = new BsonDocument
            {
                { "_id", ScrubId(realm, column) },
                { "$expr", new BsonDocument("$lte", new BsonArray { "$at", new BsonDocument("$subtract", new BsonArray { "$$NOW", (long)settle.TotalMilliseconds }) }) },
            };
            bool settled = await _scrubs.Find(s, settledFilter).Limit(1).AnyAsync(c);

            string field = "sa." + column;
            var ids = await _visibility.Find(s, new BsonDocument { { "_id.r", MongoKeys.Uuid(realm.Value) }, { field, new BsonDocument("$exists", true) } })
                .Limit(limit).Project(new BsonDocument("_id", 1)).ToListAsync(c);
            int scrubbed = 0;
            if (ids.Count > 0)
            {
                var unset = new BsonDocument(field, "");
                if (preallocated.Type == CatalogValueType.Text)
                {
                    unset.Add(MongoCatalogFilter.TokenField(column), "");
                }
                var result = await _visibility.UpdateManyAsync(s, new BsonDocument("_id", new BsonDocument("$in", new BsonArray(ids.Select(d => d["_id"])))),
                    new BsonDocument("$unset", unset), cancellationToken: c);
                scrubbed = (int)result.ModifiedCount;
            }
            if (settled && scrubbed < limit)
            {
                await _scrubs.DeleteOneAsync(s, markId, cancellationToken: c);
            }
            return scrubbed;
        }, ct);
    }

    // ---------------------------------------------------------------- namespace'ler

    public async ValueTask<IReadOnlyList<NamespaceRecord>> ListNamespacesAsync(CancellationToken ct)
    {
        var docs = await _namespaces.Find(new BsonDocument()).ToListAsync(ct);
        return docs.Select(d => new NamespaceRecord(
            new RealmId(MongoKeys.AsGuid(d["_id"])),
            d["name"].AsString,
            (Temporalio.Api.Enums.V1.NamespaceState)d["state"].AsInt32,
            d["desc"].AsString,
            d["owner"].AsString,
            TimeSpan.FromMilliseconds(d["retention_ms"].AsInt64),
            NamespaceData.Decode(d["data"].AsString),
            d["ver"].AsInt64,
            Ticks(d["created"]),
            Ticks(d["updated"]),
            d.TryGetValue("former", out var former) ? former.AsString : null,
            d.TryGetValue("deleted", out var deleted) ? Ticks(deleted) : null,
            d.TryGetValue("purged", out var purged) ? Ticks(purged) : null)).ToList();
    }

    public async ValueTask<bool> InsertNamespaceAsync(NamespaceRecord record, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(record);
        try
        {
            await _namespaces.InsertOneAsync(NamespaceDoc(record), cancellationToken: ct);
            return true;
        }
        catch (Exception ex) when (MongoErrors.IsDuplicateKey(ex))
        {
            return false; // kimlik ya da ad zaten kullanılıyor
        }
    }

    public async ValueTask<bool> UpdateNamespaceAsync(NamespaceRecord record, long expectedVersion, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(record);
        return await MongoTransactions.RunAsync(db, db.DurableTxn, async (s, c) =>
        {
            ReplaceOneResult replaced;
            try
            {
                replaced = await _namespaces.ReplaceOneAsync(s, new BsonDocument { { "_id", MongoKeys.Uuid(record.Id.Value) }, { "ver", expectedVersion } },
                    NamespaceDoc(record), cancellationToken: c);
            }
            catch (Exception ex) when (MongoErrors.IsDuplicateKey(ex))
            {
                await s.AbortTransactionAsync(c);
                return false; // yeni ad başka kayıtta
            }
            if (replaced.MatchedCount == 0)
            {
                await s.AbortTransactionAsync(c);
                return false;
            }
            if (record.PurgedAt is not null)
            {
                // Temizlik bitti: cell ilerleme kayıtları artık gereksiz.
                await _purges.DeleteManyAsync(s, new BsonDocument("_id", PurgeRange(record.Id)), cancellationToken: c);
            }
            return true;
        }, ct);
    }

    public async ValueTask MarkCellPurgedAsync(RealmId realm, CellId cell, CancellationToken ct)
    {
        await MongoTransactions.RunAsync(db, db.DurableTxn, async (s, c) =>
        {
            // Namespace temizlendi diye işaretlendiyse geç kalan düğüm yetim kayıt bırakmasın. Namespace belgesine yazılır
            // (sayaç): temizlendi işaretinin eşzamanlı yazısıyla çarpışır ve sıralanır (PostgreSQL'de FOR SHARE).
            var pinned = await _namespaces.UpdateOneAsync(s,
                new BsonDocument { { "_id", MongoKeys.Uuid(realm.Value) }, { "purged", new BsonDocument("$exists", false) } },
                new BsonDocument("$inc", new BsonDocument("purge_marks", 1L)), cancellationToken: c);
            if (pinned.MatchedCount == 0)
            {
                await s.AbortTransactionAsync(c);
                return false;
            }
            await _purges.UpdateOneAsync(s, new BsonDocument("_id", new BsonDocument { { "n", MongoKeys.Uuid(realm.Value) }, { "c", cell.Value } }),
                new BsonDocument("$setOnInsert", new BsonDocument("at", DateTime.UtcNow)), new UpdateOptions { IsUpsert = true }, c);
            return true;
        }, ct);
    }

    public async ValueTask<int> CountPurgedCellsAsync(RealmId realm, CancellationToken ct) =>
        (int)await _purges.CountDocumentsAsync(new BsonDocument("_id", PurgeRange(realm)), cancellationToken: ct);

    public async ValueTask DeleteExecutionAsync(RealmId realm, Guid runId, CancellationToken ct) =>
        await _visibility.DeleteOneAsync(new BsonDocument("_id", Id(realm, runId)), ct);

    public async ValueTask<int> DeleteRealmVisibilityAsync(RealmId realm, int limit, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        return await MongoTransactions.RunAsync(db, db.DurableTxn, async (s, c) =>
        {
            var ids = await _visibility.Find(s, new BsonDocument("_id", RealmRange(realm, "u"))).Limit(limit).Project(new BsonDocument("_id", 1)).ToListAsync(c);
            int deleted = 0;
            if (ids.Count > 0)
            {
                var result = await _visibility.DeleteManyAsync(s, new BsonDocument("_id", new BsonDocument("$in", new BsonArray(ids.Select(d => d["_id"])))),
                    cancellationToken: c);
                deleted = (int)result.DeletedCount;
            }
            if (deleted < limit)
            {
                await _aliases.DeleteManyAsync(s, new BsonDocument("_id", RealmRange(realm, "n")), cancellationToken: c);
                await _scrubs.DeleteManyAsync(s, new BsonDocument("_id", RealmRange(realm, "col")), cancellationToken: c);
            }
            return deleted;
        }, ct);
    }

    // ---------------------------------------------------------------- yardımcılar

    private static BsonDocument Id(RealmId realm, Guid runId) => new() { { "r", MongoKeys.Uuid(realm.Value) }, { "u", MongoKeys.Uuid(runId) } };

    private static BsonDocument ScrubId(RealmId realm, string column) => new() { { "r", MongoKeys.Uuid(realm.Value) }, { "col", column } };

    /// <summary>Realm'in belgeleri: <c>{r}</c> &lt;= _id &lt;= <c>{r, &lt;ikinci alan&gt;: MaxKey}</c>.</summary>
    private static BsonDocument RealmRange(RealmId realm, string second) => new()
    {
        { "$gte", new BsonDocument("r", MongoKeys.Uuid(realm.Value)) },
        { "$lte", new BsonDocument { { "r", MongoKeys.Uuid(realm.Value) }, { second, BsonMaxKey.Value } } },
    };

    private static BsonDocument PurgeRange(RealmId realm) => new()
    {
        { "$gte", new BsonDocument("n", MongoKeys.Uuid(realm.Value)) },
        { "$lte", new BsonDocument { { "n", MongoKeys.Uuid(realm.Value) }, { "c", BsonMaxKey.Value } } },
    };

    private static DateTimeOffset Ticks(BsonValue value) => new(value.AsInt64, TimeSpan.Zero);

    private static BsonDocument NamespaceDoc(NamespaceRecord r)
    {
        var doc = new BsonDocument
        {
            { "_id", MongoKeys.Uuid(r.Id.Value) },
            { "name", r.Name },
            { "state", (int)r.State },
            { "desc", r.Description },
            { "owner", r.OwnerEmail },
            { "retention_ms", (long)r.Retention.TotalMilliseconds },
            { "data", NamespaceData.Encode(r.Data) },
            { "ver", r.Version },
            { "created", r.CreatedAt.UtcTicks },
            { "updated", r.UpdatedAt.UtcTicks },
        };
        if (r.FormerName is { } former) doc["former"] = former;
        if (r.DeletedAt is { } deleted) doc["deleted"] = deleted.UtcTicks;
        if (r.PurgedAt is { } purged) doc["purged"] = purged.UtcTicks;
        return doc;
    }
}
