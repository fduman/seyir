using System.Security.Cryptography;
using System.Text;
using MongoDB.Bson;
using MongoDB.Driver;
using Seyir.Core.Ports;
using Seyir.Core.Visibility;

namespace Seyir.Persistence.Mongo;

/// <summary>Koleksiyon adları (PostgreSQL tablo adlarıyla aynı, böylece wiki ve metrikler tek sözlük kullanır).</summary>
internal static class MongoNames
{
    public const string CellLease = "cell_lease";
    public const string CellFence = "cell_fence";
    public const string CellQueue = "cell_queue";
    public const string JournalNode = "journal_node";
    public const string FlowCurrent = "flow_current";
    public const string FlowRun = "flow_run";
    public const string FlowInput = "flow_input";
    public const string LaneState = "lane_state";
    public const string LaneTask = "lane_task";
    public const string ClusterMember = "cluster_member";
    public const string ClusterSetting = "cluster_setting";
    public const string Visibility = "executions_visibility";
    public const string SearchAttributes = "search_attributes";
    public const string SearchAttributeScrub = "search_attribute_scrub";
    public const string Namespaces = "namespaces";
    public const string NamespacePurge = "namespace_purge";
    public const string NexusEndpoints = "nexus_endpoints";
    public const string NexusEndpointsVersion = "nexus_endpoints_version";
    public const string SchemaHistory = "schema_history";
    public const string SchemaLock = "schema_lock";
}

/// <summary>Bir indeks tanımı: ad, anahtarlar, benzersizlik ve kısmi filtre.</summary>
public sealed record MongoIndex(string Collection, string Name, BsonDocument Keys, bool Unique = false, BsonDocument? Partial = null)
{
    internal string Canonical =>
        $"{Collection}|{Name}|{Keys.ToJson()}|{Unique}|{Partial?.ToJson() ?? "-"}";
}

/// <summary>
/// Kodla tanımlanmış şema adımı (SQL dosyası yok, wiki 10 §13.4). İçerik: oluşturulacak koleksiyonlar ve indeksler.
/// İkisi de idempotenttir (var olan koleksiyon ve aynı tanımlı indeks hata vermez), yarıda kalan adım yeniden çalışır.
/// Checksum tanımın kanonik metninin SHA-256'sıdır: koleksiyon ya da indeks tanımı değişirse uygulanmış veritabanı açılmaz.
/// </summary>
public sealed class MongoSchemaStep : ISchemaStep
{
    public MongoSchemaStep(int version, string name, MigrationPhase phase, IReadOnlyList<string> collections, IReadOnlyList<MongoIndex> indexes)
    {
        Version = version;
        Name = name;
        Phase = phase;
        Collections = collections;
        Indexes = indexes;
        var canonical = new StringBuilder().Append(version).Append('|').Append(name).Append('|').Append((int)phase).Append('\n');
        foreach (string c in collections)
        {
            canonical.Append("c|").Append(c).Append('\n');
        }
        foreach (var index in indexes)
        {
            canonical.Append("i|").Append(index.Canonical).Append('\n');
        }
        Checksum = Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(canonical.ToString())));
    }

    public int Version { get; }
    public string Name { get; }
    public MigrationPhase Phase { get; }
    public string Checksum { get; }

    /// <summary>Mongo DDL'i transaction'a alınmaz; adım idempotenttir ve kaydı oturumun commit'inde yazılır.</summary>
    public bool Transactional => true;

    public IReadOnlyList<string> Collections { get; }
    public IReadOnlyList<MongoIndex> Indexes { get; }

    public async ValueTask ApplyAsync(ISchemaSession session, CancellationToken ct)
    {
        if (session is not MongoSchemaSession mongo)
        {
            throw new ArgumentException($"{nameof(MongoSchemaStep)} needs a {nameof(MongoSchemaSession)}.", nameof(session));
        }
        var existing = (await (await mongo.Db.Database.ListCollectionNamesAsync(cancellationToken: ct)).ToListAsync(ct)).ToHashSet(StringComparer.Ordinal);
        foreach (string name in Collections)
        {
            if (!existing.Contains(name))
            {
                try
                {
                    await mongo.Db.Database.CreateCollectionAsync(name, cancellationToken: ct);
                }
                catch (MongoCommandException ex) when (ex.Code == 48) // NamespaceExists: yarışta başkası oluşturdu
                {
                }
            }
        }
        foreach (var group in Indexes.GroupBy(i => i.Collection, StringComparer.Ordinal))
        {
            var models = group.Select(i =>
            {
                var options = new CreateIndexOptions<BsonDocument> { Name = i.Name, Unique = i.Unique };
                if (i.Partial is not null)
                {
                    options.PartialFilterExpression = i.Partial;
                }
                return new CreateIndexModel<BsonDocument>(i.Keys, options);
            });
            await mongo.Db.Collection(group.Key).Indexes.CreateManyAsync(models, ct);
        }
    }
}

/// <summary>MongoDB şema adımları. Sürüm numaraları PostgreSQL/SQLite adımlarıyla aynı tutulur (küme kapısı bu sayıyı karşılaştırır).</summary>
public static class MongoSchema
{
    private static BsonDocument Asc(params string[] fields)
    {
        var doc = new BsonDocument();
        foreach (string f in fields)
        {
            doc.Add(f, 1);
        }
        return doc;
    }

    /// <summary>
    /// Sürüm 1 (expand): bütün koleksiyonlar ve ikincil indeksler. Alfa: ilk üretim sürümüne kadar bu adım yerinde
    /// düzenlenir (checksum değişir, eski alfa veritabanları açılmaz; wiki 10 §13.1).
    /// </summary>
    public static MongoSchemaStep Baseline { get; } = new(1, "baseline", MigrationPhase.Expand,
        [
            MongoNames.CellLease, MongoNames.CellFence, MongoNames.CellQueue, MongoNames.JournalNode,
            MongoNames.FlowCurrent, MongoNames.FlowRun, MongoNames.FlowInput,
            MongoNames.LaneState, MongoNames.LaneTask,
            MongoNames.ClusterMember, MongoNames.ClusterSetting,
            MongoNames.Visibility, MongoNames.SearchAttributes, MongoNames.SearchAttributeScrub,
            MongoNames.Namespaces, MongoNames.NamespacePurge,
        ],
        [
            // Run silmede ağacı ve ağaçtan run'ı bulmak için (PostgreSQL: flow_run_by_tree).
            new(MongoNames.FlowRun, "flow_run_by_tree", Asc("_id.c", "tree")),
            new(MongoNames.Namespaces, "namespaces_name", Asc("name"), Unique: true),
            new(MongoNames.SearchAttributes, "search_attributes_column", Asc("_id.r", "col"), Unique: true),
            .. VisibilityIndexes(),
        ]);

    /// <summary>
    /// Görünürlük indeksleri (PostgreSQL: vis_*). Hepsi realm ile başlar ve varsayılan sırayla (<c>ck</c>, başlangıç, run
    /// kimliği azalan) biter: tek alanlı eşitlik filtresi sıralamayı da indeksten alır. Her belgede dolu alanların indeksi
    /// tamdır; search attribute'lar ve çoğu belgede boş alanlar kısmidir (<c>$exists: true</c>): değeri olmayan belge
    /// indekse girmez. Keyword listeleri ve Text kelimeleri dizi olduğu için çok anahtarlıdır (multikey).
    /// </summary>
    private static IEnumerable<MongoIndex> VisibilityIndexes()
    {
        static BsonDocument Keys(string? field)
        {
            var keys = new BsonDocument("_id.r", 1);
            if (field is not null)
            {
                keys.Add(field, 1);
            }
            keys.Add("ck", -1);
            keys.Add("start_time", -1);
            keys.Add("_id.u", -1);
            return keys;
        }
        static MongoIndex Full(string name, string? field) => new(MongoNames.Visibility, name, Keys(field));
        static MongoIndex Partial(string name, string field) =>
            new(MongoNames.Visibility, name, Keys(field), Partial: new BsonDocument(field, new BsonDocument("$exists", true)));

        yield return Full("vis_default", null);
        foreach (string field in new[] { "workflow_id", "workflow_type_name", "status", "task_queue", "execution_time", "root_workflow_id" })
        {
            yield return Full("vis_by_" + field, field);
        }
        foreach (string field in new[] { "parent_workflow_id", "history_length", "execution_duration", "state_transition_count" })
        {
            yield return Partial("vis_by_" + field, field);
        }
        // Filtresiz her sorguya eklenen "bölüm boş" koşulunu karşılar: tam indeks.
        yield return Full("vis_by_division", "sa." + VisibilityQueries.NamespaceDivisionName);
        // Önceden tanımlı search attribute'lar (VisibilityQueries'deki liste; bölüm yukarıda).
        foreach (string name in new[]
        {
            "TemporalChangeVersion", "BinaryChecksums", "BuildIds", "BatcherUser", "TemporalScheduledStartTime", "TemporalScheduledById",
            "TemporalSchedulePaused",
        })
        {
            yield return Partial("vis_by_" + name.ToLowerInvariant(), "sa." + name);
        }
        foreach (var column in VisibilityQueries.PreallocatedColumns.Values)
        {
            yield return column.Type == CatalogValueType.Text
                ? Partial("vis_by_" + column.Name.ToLowerInvariant(), "tok." + column.Name)
                : Partial("vis_by_" + column.Name.ToLowerInvariant(), "sa." + column.Name);
        }
    }

    /// <summary>Sürüm 2 (contract): küme biçim düzeyi 2, batch flow'u (PostgreSQL: 0002_contract_format_batch). Şema değişikliği yok.</summary>
    public static MongoSchemaStep FormatBatch { get; } = new(2, "contract_format_batch", MigrationPhase.Contract, [], []);

    /// <summary>
    /// Sürüm 3 (expand): <c>TemporalPauseInfo</c> sorgulanabilir (PostgreSQL: 0003_visibility_pause_info). Alan
    /// <c>sa</c> belgesinde zaten yazılır; adım yalnızca kısmi indeksi ekler.
    /// </summary>
    public static MongoSchemaStep VisibilityPauseInfo { get; } = new(3, "visibility_pause_info", MigrationPhase.Expand, [],
        [
            new(MongoNames.Visibility, "vis_by_temporalpauseinfo",
                new BsonDocument { { "_id.r", 1 }, { "sa.TemporalPauseInfo", 1 }, { "ck", -1 }, { "start_time", -1 }, { "_id.u", -1 } },
                Partial: new BsonDocument("sa.TemporalPauseInfo", new BsonDocument("$exists", true))),
        ]);

    /// <summary>
    /// Sürüm 4 (expand): lane işleri öncelik seviyesi ve pass ile (PostgreSQL: 0004_lane_task_subqueue). Şema değişikliği
    /// yok: varsayılan seviyede pass'siz işler eski <c>_id</c> biçiminde kalır, diğerleri yeni biçimlerde yazılır
    /// (<see cref="MongoLaneStore"/>).
    /// </summary>
    public static MongoSchemaStep LaneTaskSubqueue { get; } = new(4, "lane_task_subqueue", MigrationPhase.Expand, [], []);

    /// <summary>
    /// Sürüm 5 (contract): bütün düğümler lane işlerini öncelik sırasıyla okuyor (<c>RecordFormats.LanePriority</c>,
    /// PostgreSQL: 0005_contract_format_lane_priority). O zamana kadar lane yalnızca eski <c>_id</c> biçimini yazar.
    /// </summary>
    public static MongoSchemaStep FormatLanePriority { get; } = new(5, "contract_format_lane_priority", MigrationPhase.Contract, [], []);

    /// <summary>
    /// Sürüm 6 (expand): Nexus endpoint kayıtları ve tablo sürümü (PostgreSQL: 0006_nexus_endpoints). Sürüm belgesi ilk
    /// yazıda oluşur (<see cref="MongoNexusEndpointStore"/>).
    /// </summary>
    public static MongoSchemaStep NexusEndpoints { get; } = new(6, "nexus_endpoints", MigrationPhase.Expand,
        [MongoNames.NexusEndpoints, MongoNames.NexusEndpointsVersion],
        [new(MongoNames.NexusEndpoints, "nexus_endpoints_name", Asc("name"), Unique: true)]);

    /// <summary>
    /// Sürüm 7 (contract): bütün düğümler Nexus işlemlerini tanıyor (<c>RecordFormats.NexusOperation</c>, PostgreSQL:
    /// 0007_contract_format_nexus_operation). İşlemler <c>flow_run</c> belgesinin <c>nexus</c> alanında durur; alan ilk işlemle oluşur.
    /// </summary>
    public static MongoSchemaStep FormatNexusOperation { get; } = new(7, "contract_format_nexus_operation", MigrationPhase.Contract, [], []);

    /// <summary>
    /// Sürüm 8 (contract): bütün düğümler tamamlanma geri çağrılarını tanıyor (<c>RecordFormats.NexusCallback</c>, PostgreSQL:
    /// 0008_contract_format_nexus_callback). <c>flow_run</c> belgesinin <c>callbacks</c> alanında dururlar; alan ilkiyle oluşur.
    /// </summary>
    public static MongoSchemaStep FormatNexusCallback { get; } = new(8, "contract_format_nexus_callback", MigrationPhase.Contract, [], []);

    public static IReadOnlyList<ISchemaStep> Steps { get; } =
        [Baseline, FormatBatch, VisibilityPauseInfo, LaneTaskSubqueue, FormatLanePriority, NexusEndpoints, FormatNexusOperation, FormatNexusCallback];
}

/// <summary>
/// MongoDB migration oturumu.
/// - Kilit: <c>schema_lock</c> belgesinde süreli kira (sunucu saatiyle, <c>$$NOW</c>; upsert filtresinde <c>$expr</c>
///   kullanılamadığı için önce belge eklenir, sonra koşullu güncellenir). Süresi dolmuş kilit devralınabilir:
///   çöken bir düğüm kümeyi kilitli bırakmaz. Alınamazsa 1 sn aralıkla, varsayılan 5 dk dener (PostgreSQL ile aynı).
/// - Mongo DDL'i transaction'a alınamaz: adımlar idempotenttir. Geçmiş kayıtları <see cref="CommitAsync"/>'te yazılır;
///   commit edilmeden kapatılan oturumun adımları kaydedilmez ve sonraki açılışta yeniden çalışır ("geri alma" karşılığı).
/// </summary>
public sealed class MongoSchemaSession(MongoContext db, TimeSpan? lockTimeout = null) : ISchemaSession
{
    private static readonly TimeSpan LockLease = TimeSpan.FromMinutes(10);

    private readonly TimeSpan _lockTimeout = lockTimeout ?? TimeSpan.FromMinutes(5);
    private readonly Guid _owner = Guid.CreateVersion7();
    private readonly List<BsonDocument> _records = [];
    private bool _locked;

    public MongoContext Db => db;

    public async ValueTask AcquireLockAsync(CancellationToken ct)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
        timeout.CancelAfter(_lockTimeout);
        try
        {
            while (!await TryLockAsync(timeout.Token))
            {
                await Task.Delay(TimeSpan.FromSeconds(1), timeout.Token);
            }
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            throw new TimeoutException($"Another migration holds the schema lock; gave up after {_lockTimeout}.");
        }
        _locked = true;
    }

    private async Task<bool> TryLockAsync(CancellationToken ct)
    {
        var locks = db.Collection(MongoNames.SchemaLock);
        // Upsert filtresinde $expr kullanılamaz: belge önce (süresi dolmuş hâliyle) yoksa eklenir, sonra koşullu güncellenir.
        await locks.UpdateOneAsync(new BsonDocument("_id", "migration"),
            new BsonDocument("$setOnInsert", new BsonDocument("expires", new BsonDateTime(0))), new UpdateOptions { IsUpsert = true }, ct);
        // Yalnızca süresi dolmuşsa ya da zaten bizimse alınır; başkasının canlı kilidi filtreye uymaz.
        var filter = new BsonDocument
        {
            { "_id", "migration" },
            { "$or", new BsonArray { new BsonDocument("owner", MongoKeys.Uuid(_owner)), new BsonDocument("$expr", new BsonDocument("$lt", new BsonArray { "$expires", "$$NOW" })) } },
        };
        var update = new BsonDocumentStagePipelineDefinition<BsonDocument, BsonDocument>(
        [
            new BsonDocument("$set", new BsonDocument
            {
                { "owner", MongoKeys.Uuid(_owner) },
                { "expires", new BsonDocument("$add", new BsonArray { "$$NOW", (long)LockLease.TotalMilliseconds }) },
            }),
        ]);
        var result = await locks.UpdateOneAsync(filter, update, cancellationToken: ct);
        return result.MatchedCount == 1;
    }

    public async ValueTask<IReadOnlyDictionary<int, AppliedStep>> GetAppliedAsync(CancellationToken ct)
    {
        var applied = new Dictionary<int, AppliedStep>();
        var docs = await db.Collection(MongoNames.SchemaHistory).Find(FilterDefinition<BsonDocument>.Empty).ToListAsync(ct);
        foreach (var doc in docs)
        {
            applied[doc["_id"].AsInt32] = new AppliedStep(doc["checksum"].AsString, (MigrationPhase)doc["phase"].AsInt32);
        }
        return applied;
    }

    public ValueTask RecordAppliedAsync(ISchemaStep step, TimeSpan duration, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(step);
        _records.Add(new BsonDocument
        {
            { "_id", step.Version },
            { "name", step.Name },
            { "checksum", step.Checksum },
            { "phase", (int)step.Phase },
            { "applied_at", DateTime.UtcNow },
            { "duration_ms", (long)duration.TotalMilliseconds },
        });
        return ValueTask.CompletedTask;
    }

    public async ValueTask CommitAsync(CancellationToken ct)
    {
        var history = db.Collection(MongoNames.SchemaHistory);
        foreach (var record in _records)
        {
            await history.ReplaceOneAsync(new BsonDocument("_id", record["_id"]), record, new ReplaceOptions { IsUpsert = true }, ct);
        }
        _records.Clear();
    }

    public async ValueTask DisposeAsync()
    {
        _records.Clear();
        if (_locked)
        {
            _locked = false;
            await db.Collection(MongoNames.SchemaLock).DeleteOneAsync(
                new BsonDocument { { "_id", "migration" }, { "owner", MongoKeys.Uuid(_owner) } }, CancellationToken.None);
        }
    }
}
