using MongoDB.Bson;
using MongoDB.Driver;
using Seyir.Core.Ports;

namespace Seyir.Persistence.Mongo;

/// <summary>
/// IMembershipStore'un MongoDB uygulaması. Belge <c>{_id: node_id, addr, sid, ss, sv, hb, exp}</c>. Bütün zamanlar
/// sunucuda <c>$$NOW</c> ile hesaplanır (düğüm saatleri canlılığa karışmaz; PostgreSQL'deki <c>clock_timestamp()</c>).
/// Her işlem tek belgelik, tek gidiş-dönüşlük bir yazıdır.
/// </summary>
public sealed class MongoMembershipStore(MongoContext db) : IMembershipStore
{
    private readonly IMongoCollection<BsonDocument> _members = db.Collection(MongoNames.ClusterMember);

    public async ValueTask<bool> HeartbeatAsync(MemberHeartbeat heartbeat, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrEmpty(heartbeat.NodeId);
        // Upsert filtresinde $expr kullanılamaz (sunucu hatası 224): filtre yalnızca _id'dir, koşul boru hattının içinde.
        // Kayıt yoksa, oturum daha yeni ya da aynıysa, ya da eski kaydın süresi dolduysa alanlar yazılır; yoksa korunur.
        // Yazılıp yazılmadığı dönen belgedeki oturumdan anlaşılır.
        var take = new BsonDocument("$or", new BsonArray
        {
            new BsonDocument("$eq", new BsonArray { new BsonDocument("$type", "$ss"), "missing" }),
            new BsonDocument("$lte", new BsonArray { "$ss", heartbeat.SessionStartTicks }),
            new BsonDocument("$lte", new BsonArray { "$exp", "$$NOW" }),
        });
        BsonValue If(BsonValue value, string field) => new BsonDocument("$cond", new BsonArray { "$_take", value, "$" + field });
        var pipeline = new BsonDocumentStagePipelineDefinition<BsonDocument, BsonDocument>(
        [
            new BsonDocument("$set", new BsonDocument("_take", take)),
            new BsonDocument("$set", new BsonDocument
            {
                { "addr", If(new BsonDocument("$literal", heartbeat.Address), "addr") },
                { "sid", If(MongoKeys.Uuid(heartbeat.SessionId), "sid") },
                { "ss", If(heartbeat.SessionStartTicks, "ss") },
                { "sv", If(heartbeat.SchemaVersion, "sv") },
                { "hb", If("$$NOW", "hb") },
                { "exp", If(new BsonDocument("$add", new BsonArray { "$$NOW", (long)heartbeat.Ttl.TotalMilliseconds }), "exp") },
            }),
            new BsonDocument("$unset", "_take"),
        ]);
        var doc = await _members.FindOneAndUpdateAsync(new BsonDocument("_id", heartbeat.NodeId), new PipelineUpdateDefinition<BsonDocument>(pipeline),
            new FindOneAndUpdateOptions<BsonDocument> { IsUpsert = true, ReturnDocument = ReturnDocument.After }, ct);
        return MongoKeys.AsGuid(doc["sid"]) == heartbeat.SessionId && doc["ss"].AsInt64 == heartbeat.SessionStartTicks;
    }

    public async ValueTask<IReadOnlyList<MemberRecord>> ListLiveAsync(CancellationToken ct)
    {
        // Sıra: _id'nin ikili (UTF-8) karşılaştırması, ASCII'de ordinal sırayla aynı.
        var docs = await _members.Find(new BsonDocument("$expr", new BsonDocument("$gt", new BsonArray { "$exp", "$$NOW" })))
            .Sort(new BsonDocument("_id", 1)).ToListAsync(ct);
        return docs.Select(d => new MemberRecord(d["_id"].AsString, d["addr"].AsString, MongoKeys.AsGuid(d["sid"]), d["ss"].AsInt64, d["sv"].AsInt32,
            new DateTimeOffset(d["hb"].ToUniversalTime()), new DateTimeOffset(d["exp"].ToUniversalTime()))).ToList();
    }

    public async ValueTask LeaveAsync(string nodeId, Guid sessionId, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrEmpty(nodeId);
        await _members.DeleteOneAsync(new BsonDocument { { "_id", nodeId }, { "sid", MongoKeys.Uuid(sessionId) } }, ct);
    }

    public async ValueTask<int> PruneAsync(TimeSpan expiredFor, CancellationToken ct)
    {
        var cutoff = new BsonDocument("$subtract", new BsonArray { "$$NOW", (long)expiredFor.TotalMilliseconds });
        var deleted = await _members.DeleteManyAsync(new BsonDocument("$expr", new BsonDocument("$lt", new BsonArray { "$exp", cutoff })), ct);
        return (int)deleted.DeletedCount;
    }
}

/// <summary>IClusterSettingsStore'un MongoDB uygulaması: <c>$setOnInsert</c> upsert'i, yarışta ilk yazan kazanır.</summary>
public sealed class MongoClusterSettingsStore(MongoContext db) : IClusterSettingsStore
{
    private readonly IMongoCollection<BsonDocument> _settings = db.Collection(MongoNames.ClusterSetting);

    public async ValueTask<string> GetOrInitAsync(string name, string proposed, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrEmpty(name);
        ArgumentNullException.ThrowIfNull(proposed);
        try
        {
            var doc = await _settings.FindOneAndUpdateAsync(new BsonDocument("_id", name), new BsonDocument("$setOnInsert", new BsonDocument("v", proposed)),
                new FindOneAndUpdateOptions<BsonDocument> { IsUpsert = true, ReturnDocument = ReturnDocument.After }, ct);
            return doc["v"].AsString;
        }
        catch (Exception ex) when (MongoErrors.IsDuplicateKey(ex))
        {
            // Eşzamanlı ilk yazım: diğer upsert kazandı, kayıtlı değer okunur.
            var doc = await _settings.Find(new BsonDocument("_id", name)).FirstOrDefaultAsync(ct);
            return doc?["v"].AsString ?? throw new InvalidOperationException($"Cluster setting '{name}' could not be read.");
        }
    }

    public async ValueTask<string?> GetAsync(string name, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrEmpty(name);
        var doc = await _settings.Find(new BsonDocument("_id", name)).FirstOrDefaultAsync(ct);
        return doc?["v"].AsString;
    }

    public async ValueTask<bool> CompareAndSetAsync(string name, string? expected, string value, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrEmpty(name);
        ArgumentNullException.ThrowIfNull(value);
        if (expected is not null)
        {
            var updated = await _settings.UpdateOneAsync(new BsonDocument { { "_id", name }, { "v", expected } },
                new BsonDocument("$set", new BsonDocument("v", value)), cancellationToken: ct);
            return updated.MatchedCount == 1;
        }
        try
        {
            await _settings.InsertOneAsync(new BsonDocument { { "_id", name }, { "v", value } }, cancellationToken: ct);
            return true;
        }
        catch (Exception ex) when (MongoErrors.IsDuplicateKey(ex))
        {
            return false;
        }
    }
}
