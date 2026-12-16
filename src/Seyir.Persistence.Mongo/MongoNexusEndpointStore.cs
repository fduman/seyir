using MongoDB.Bson;
using MongoDB.Driver;
using Seyir.Core.Ports;

namespace Seyir.Persistence.Mongo;

/// <summary>
/// INexusEndpointStore'un MongoDB uygulaması. Belge: <c>{_id: uuid, name, ver, d: blob}</c>; tablo sürümü
/// <c>nexus_endpoints_version</c>'daki tek belgede (<c>{_id: 1, ver}</c>, ilk yazıda oluşur). Her yazı önce onu artırır:
/// eşzamanlı iki yazı orada çakışır (WriteConflict) ve sürücü kaybedeni yeni anlık görüntüyle baştan çalıştırır.
/// </summary>
public sealed class MongoNexusEndpointStore(MongoContext db) : INexusEndpointStore
{
    private static readonly BsonDocument VersionId = new("_id", 1);

    private readonly IMongoCollection<BsonDocument> _endpoints = db.Collection(MongoNames.NexusEndpoints);
    private readonly IMongoCollection<BsonDocument> _version = db.Collection(MongoNames.NexusEndpointsVersion);

    public async ValueTask<long> GetVersionAsync(CancellationToken ct) =>
        (await _version.Find(VersionId).FirstOrDefaultAsync(ct))?["ver"].ToInt64() ?? 0;

    public async ValueTask<NexusEndpointTable> ListAsync(CancellationToken ct)
    {
        long version = await GetVersionAsync(ct); // satırlardan önce (port sözleşmesi)
        var docs = await _endpoints.Find(new BsonDocument()).Sort(new BsonDocument("_id", 1)).ToListAsync(ct);
        return new NexusEndpointTable(version,
            [.. docs.Select(d => new NexusEndpointRow(MongoKeys.AsGuid(d["_id"]), d["name"].AsString, d["ver"].ToInt64(), MongoKeys.AsBlob(d["d"])))]);
    }

    public ValueTask<NexusEndpointWrite> CreateAsync(Guid id, string name, Blob data, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrEmpty(name);
        return WriteAsync(async (session, token) =>
        {
            if (await NameTakenAsync(session, id, name, token))
            {
                return new NexusEndpointWrite(NexusEndpointWriteOutcome.NameTaken, 0);
            }
            await _endpoints.InsertOneAsync(session,
                new BsonDocument { { "_id", MongoKeys.Uuid(id) }, { "name", name }, { "ver", 1L }, { "d", MongoKeys.Blob(data) } }, cancellationToken: token);
            return new NexusEndpointWrite(NexusEndpointWriteOutcome.Saved, 1);
        }, w => w.Outcome == NexusEndpointWriteOutcome.Saved, ct);
    }

    public ValueTask<NexusEndpointWrite> UpdateAsync(Guid id, long expectedVersion, string name, Blob data, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrEmpty(name);
        return WriteAsync(async (session, token) =>
        {
            var byId = new BsonDocument("_id", MongoKeys.Uuid(id));
            if (await _endpoints.Find(session, byId).FirstOrDefaultAsync(token) is not { } doc)
            {
                return new NexusEndpointWrite(NexusEndpointWriteOutcome.NotFound, 0);
            }
            if (doc["ver"].ToInt64() is var current && current != expectedVersion)
            {
                return new NexusEndpointWrite(NexusEndpointWriteOutcome.VersionMismatch, current);
            }
            if (await NameTakenAsync(session, id, name, token))
            {
                return new NexusEndpointWrite(NexusEndpointWriteOutcome.NameTaken, expectedVersion);
            }
            await _endpoints.UpdateOneAsync(session, byId, new BsonDocument("$set",
                new BsonDocument { { "name", name }, { "ver", expectedVersion + 1 }, { "d", MongoKeys.Blob(data) } }), cancellationToken: token);
            return new NexusEndpointWrite(NexusEndpointWriteOutcome.Saved, expectedVersion + 1);
        }, w => w.Outcome == NexusEndpointWriteOutcome.Saved, ct);
    }

    public ValueTask<bool> DeleteAsync(Guid id, CancellationToken ct) => WriteAsync(async (session, token) =>
        (await _endpoints.DeleteOneAsync(session, new BsonDocument("_id", MongoKeys.Uuid(id)), cancellationToken: token)).DeletedCount == 1,
        deleted => deleted, ct);

    private async ValueTask<T> WriteAsync<T>(Func<IClientSessionHandle, CancellationToken, Task<T>> work, Func<T, bool> saved, CancellationToken ct) =>
        await MongoTransactions.RunAsync(db, db.DurableTxn, async (session, token) =>
        {
            await _version.UpdateOneAsync(session, VersionId, new BsonDocument("$inc", new BsonDocument("ver", 1L)),
                new UpdateOptions { IsUpsert = true }, token);
            T result = await work(session, token);
            if (!saved(result))
            {
                await session.AbortTransactionAsync(token);
            }
            return result;
        }, ct);

    private async Task<bool> NameTakenAsync(IClientSessionHandle session, Guid id, string name, CancellationToken ct) =>
        await _endpoints.Find(session, new BsonDocument { { "name", name }, { "_id", new BsonDocument("$ne", MongoKeys.Uuid(id)) } }).AnyAsync(ct);
}
