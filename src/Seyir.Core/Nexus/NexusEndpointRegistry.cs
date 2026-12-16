using System.Collections.Frozen;
using Google.Protobuf.WellKnownTypes;
using Seyir.Core.Flows;
using Seyir.Core.Ports;
using Seyir.Protocol.Persistence;

namespace Seyir.Core.Nexus;

/// <summary>
/// Kayıtlı bir Nexus endpoint'i. Nexus, bir workflow'un başka bir namespace'teki işlemi adıyla çağırmasını sağlar; endpoint
/// o adı hedefe (bir namespace ve task queue, ya da dış bir adres) bağlar. <paramref name="Data"/> paylaşılır, değiştirilmez.
/// </summary>
public sealed record NexusEndpoint(Guid Id, string Name, long Version, NexusEndpointData Data)
{
    /// <summary>Worker hedefinin namespace'i; dış hedefte null.</summary>
    public RealmId? TargetRealm =>
        Data.Worker is { } worker && Guid.TryParse(worker.NamespaceId, out var id) ? new RealmId(id) : null;
}

/// <summary>
/// Kümenin Nexus endpoint kayıtları, bellekte (Temporal: nexus endpoint registry). Arka plan döngüsü yoktur: liste ilk
/// kullanımda okunur; sonraki kullanımda <see cref="RefreshInterval"/> geçmişse ya da başka bir düğüm değişiklik
/// bildirmişse (<see cref="Invalidate"/>) önce yalnızca tablo sürümü okunur, farklıysa liste yenilenir. Böylece Nexus
/// kullanmayan küme veritabanına hiç gitmez. Bulunamayan ad listeyi beklemeden yenilettirir (düğüm başına en çok
/// <see cref="MissRefreshInterval"/>'da bir): bildirim kaybolsa da yeni endpoint hemen bulunur. Depo okunamazsa son
/// okunan liste kullanılır.
/// </summary>
public sealed class NexusEndpointRegistry(INexusEndpointStore store, TimeProvider? time = null)
{
    /// <summary>Endpoint tablosunu açan şema adımı (üç depoda aynı).</summary>
    public const int SchemaVersion = 6;

    public static readonly TimeSpan RefreshInterval = TimeSpan.FromSeconds(5);

    public static readonly TimeSpan MissRefreshInterval = TimeSpan.FromSeconds(1);

    /// <summary>Depo okunamadıktan sonra, eski liste varken yeniden denemeden önce beklenen süre.</summary>
    private static readonly TimeSpan FailureBackoff = TimeSpan.FromSeconds(1);

    private static readonly TimeSpan LoadTimeout = TimeSpan.FromSeconds(5);

    private readonly TimeProvider _time = time ?? TimeProvider.System;
    private readonly Lock _sync = new();
    private volatile Snapshot? _snapshot;
    private long _generation;
    private long _loadingGeneration;
    private Task<Snapshot>? _loading;
    private long? _missedAt;
    private long? _failedAt;

    /// <param name="Generation">Okuma başlarken geçerli olan kuşak: daha yeni bir <see cref="Invalidate"/> listeyi bayatlatır.</param>
    private sealed record Snapshot(long Version, long Generation, long CheckedAt, IReadOnlyList<NexusEndpoint> All,
        FrozenDictionary<string, NexusEndpoint> ByName, FrozenDictionary<Guid, NexusEndpoint> ById);

    /// <summary>Endpoint'ler değişmiş olabilir: sonraki kullanım tablo sürümünü denetler.</summary>
    public void Invalidate() => Interlocked.Increment(ref _generation);

    /// <summary>Adın endpoint'i; kayıtlı değilse null.</summary>
    public async ValueTask<NexusEndpoint?> FindAsync(string name, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(name);
        var snapshot = await SnapshotAsync(ct);
        if (snapshot.ByName.TryGetValue(name, out var endpoint) || !TakeMiss())
        {
            return endpoint;
        }
        Invalidate();
        return (await SnapshotAsync(ct)).ByName.GetValueOrDefault(name);
    }

    /// <summary>
    /// Önceden çözülmüş endpoint: kimliğiyle, o kayıt silindiyse adıyla (aynı adla yeniden kurulmuş olabilir). Yoksa null.
    /// </summary>
    public async ValueTask<NexusEndpoint?> FindAsync(Guid id, string name, CancellationToken ct) =>
        (await SnapshotAsync(ct)).ById.GetValueOrDefault(id) ?? await FindAsync(name, ct);

    /// <summary>
    /// <see cref="FindAsync(Guid, string, CancellationToken)"/> gibi, ama "yok" cevabı depodan doğrulanır: işlemi kalıcı olarak
    /// başarısız yapacak karar bayat listeyle verilmez. Depo okunamazsa <see cref="RelayUnavailableException"/> (çağrı yinelenir).
    /// </summary>
    public async ValueTask<NexusEndpoint?> FindVerifiedAsync(Guid id, string name, CancellationToken ct)
    {
        if (await FindAsync(id, name, ct) is { } known)
        {
            return known;
        }
        try
        {
            var current = await CurrentAsync(ct);
            return current.ById.GetValueOrDefault(id) ?? current.ByName.GetValueOrDefault(name);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException && !ct.IsCancellationRequested)
        {
            throw new RelayUnavailableException($"Nexus endpoint {name} could not be verified: {ex.Message}", ex);
        }
    }

    /// <summary>Bütün endpoint'ler, kimlik sırasıyla; depodaki güncel hâli (yönetim çağrıları için).</summary>
    public async ValueTask<IReadOnlyList<NexusEndpoint>> ListAsync(CancellationToken ct) => (await CurrentAsync(ct)).All;

    /// <summary>Kimliğin endpoint'i, depodaki güncel hâli; yoksa null.</summary>
    public async ValueTask<NexusEndpoint?> GetAsync(Guid id, CancellationToken ct) => (await CurrentAsync(ct)).ById.GetValueOrDefault(id);

    /// <summary>
    /// Yeni endpoint; ad kayıtlıysa null. <paramref name="spec"/>'in zamanları burada atanır.
    /// </summary>
    public async ValueTask<NexusEndpoint?> CreateAsync(string name, NexusEndpointData spec, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(spec);
        var data = spec.Clone();
        data.CreatedTime = Timestamp.FromDateTimeOffset(_time.GetUtcNow());
        data.ModifiedTime = null;
        var id = Guid.CreateVersion7();
        try
        {
            var write = await store.CreateAsync(id, name, FlowCodec.Encode(data), ct);
            return write.Outcome == NexusEndpointWriteOutcome.Saved ? new NexusEndpoint(id, name, write.CurrentVersion, data) : null;
        }
        finally
        {
            Invalidate(); // sonucu bilinmeyen yazı da işlenmiş olabilir
        }
    }

    /// <summary>
    /// Endpoint'in adını ve gövdesini değiştirir; ilk kayıt zamanı korunur. Reddedilirse endpoint null, sonuç nedenini söyler.
    /// </summary>
    public async ValueTask<(NexusEndpointWrite Write, NexusEndpoint? Endpoint)> UpdateAsync(
        Guid id, long expectedVersion, string name, NexusEndpointData spec, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(spec);
        if (await GetAsync(id, ct) is not { } current)
        {
            return (new NexusEndpointWrite(NexusEndpointWriteOutcome.NotFound, 0), null);
        }
        if (current.Version != expectedVersion)
        {
            return (new NexusEndpointWrite(NexusEndpointWriteOutcome.VersionMismatch, current.Version), null);
        }
        var data = spec.Clone();
        data.CreatedTime = current.Data.CreatedTime;
        data.ModifiedTime = Timestamp.FromDateTimeOffset(_time.GetUtcNow());
        try
        {
            var write = await store.UpdateAsync(id, expectedVersion, name, FlowCodec.Encode(data), ct);
            return (write, write.Outcome == NexusEndpointWriteOutcome.Saved ? new NexusEndpoint(id, name, write.CurrentVersion, data) : null);
        }
        finally
        {
            Invalidate();
        }
    }

    /// <summary>Endpoint'i siler; yoksa false.</summary>
    public async ValueTask<bool> DeleteAsync(Guid id, CancellationToken ct)
    {
        try
        {
            return await store.DeleteAsync(id, ct);
        }
        finally
        {
            Invalidate();
        }
    }

    private bool TakeMiss()
    {
        lock (_sync)
        {
            long now = _time.GetTimestamp();
            if (_missedAt is { } last && _time.GetElapsedTime(last, now) < MissRefreshInterval)
            {
                return false;
            }
            _missedAt = now;
            return true;
        }
    }

    /// <summary>Depodan doğrulanmış liste; okunamazsa hata çağırana geçer.</summary>
    private async ValueTask<Snapshot> CurrentAsync(CancellationToken ct)
    {
        Invalidate();
        return await LoadAsync().WaitAsync(ct);
    }

    private async ValueTask<Snapshot> SnapshotAsync(CancellationToken ct)
    {
        var known = _snapshot;
        if (known is not null && known.Generation == Interlocked.Read(ref _generation)
            && _time.GetElapsedTime(known.CheckedAt) < RefreshInterval)
        {
            return known;
        }
        if (known is not null && RecentlyFailed())
        {
            return known;
        }
        try
        {
            return await LoadAsync().WaitAsync(ct);
        }
        catch (Exception ex) when (known is not null && ex is not OutOfMemoryException && !ct.IsCancellationRequested)
        {
            return known;
        }
    }

    private bool RecentlyFailed()
    {
        lock (_sync)
        {
            return _failedAt is { } at && _time.GetElapsedTime(at) < FailureBackoff;
        }
    }

    /// <summary>Okumayı başlatır ya da aynı kuşak için sürene katılır (daha eski kuşağın okuması değişikliği görmemiş olabilir).</summary>
    private Task<Snapshot> LoadAsync()
    {
        lock (_sync)
        {
            long generation = Interlocked.Read(ref _generation);
            if (_loading is { IsCompleted: false } running && _loadingGeneration == generation)
            {
                return running;
            }
            _loadingGeneration = generation;
            return _loading = Task.Run(() => ReadAsync(generation));
        }
    }

    private async Task<Snapshot> ReadAsync(long generation)
    {
        try
        {
            using var limit = new CancellationTokenSource(LoadTimeout);
            var known = _snapshot;
            long checkedAt = _time.GetTimestamp();
            Snapshot read;
            if (known is not null && await store.GetVersionAsync(limit.Token) == known.Version)
            {
                read = known with { Generation = generation, CheckedAt = checkedAt };
            }
            else
            {
                var table = await store.ListAsync(limit.Token);
                var all = table.Rows.Select(r => new NexusEndpoint(r.Id, r.Name, r.Version, FlowCodec.Decode(r.Data, NexusEndpointData.Parser))).ToList();
                read = new Snapshot(table.Version, generation, checkedAt, all,
                    all.ToFrozenDictionary(e => e.Name, StringComparer.Ordinal), all.ToFrozenDictionary(e => e.Id));
            }
            lock (_sync)
            {
                _failedAt = null;
                if (_snapshot is not { } current || current.Generation <= generation)
                {
                    _snapshot = read;
                }
            }
            return read;
        }
        catch
        {
            lock (_sync)
            {
                _failedAt = _time.GetTimestamp();
            }
            throw;
        }
    }
}
