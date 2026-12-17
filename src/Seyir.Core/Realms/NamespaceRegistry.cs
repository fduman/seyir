using System.Collections.Concurrent;
using Seyir.Core.Ports;
using Temporalio.Api.Enums.V1;

namespace Seyir.Core.Realms;

/// <summary>Namespace kayıtlı değil (Temporal: NamespaceNotFound).</summary>
public sealed class NamespaceNotFoundException(string name) : Exception($"Namespace {name} is not found.")
{
    public string Namespace { get; } = name;
}

/// <summary>Namespace zaten kayıtlı (Temporal: NamespaceAlreadyExists).</summary>
public sealed class NamespaceAlreadyExistsException(string name) : Exception($"Namespace \"{name}\" already exists")
{
    public string Namespace { get; } = name;
}

/// <summary>Namespace'in durumu işleme izin vermiyor (Temporal: NamespaceInvalidState).</summary>
public sealed class NamespaceInvalidStateException(string name, NamespaceState state, IReadOnlyList<NamespaceState> allowed)
    : Exception($"Namespace {name} is in invalid state: {state}. Allowed states: [{string.Join(" ", allowed)}].")
{
    public string Namespace { get; } = name;
    public NamespaceState State { get; } = state;
    public IReadOnlyList<NamespaceState> Allowed { get; } = allowed;
}

/// <summary>Namespace kaydı geçersiz (Temporal: InvalidArgument; mesaj Temporal'ınki).</summary>
public sealed class NamespaceRequestException(string message) : Exception(message);

/// <summary>Namespace kayıtları depodan okunamıyor ve eski liste de yok (Unavailable).</summary>
public sealed class NamespaceRegistryUnavailableException(string message, Exception inner) : Exception(message, inner);

/// <summary>Namespace kısa süre önce silindi; aynı adla yeniden kayıt bekleme süresinden sonra (Unavailable).</summary>
public sealed class NamespaceRecentlyDeletedException(string name)
    : Exception($"Namespace {name} was deleted recently; it can be registered again shortly.")
{
    public string Namespace { get; } = name;
}

/// <summary>Namespace silinemez (Temporal: korunan namespace, FailedPrecondition).</summary>
public sealed class NamespaceProtectedException(string name) : Exception($"namespace {name} is protected from deletion")
{
    public string Namespace { get; } = name;
}

/// <summary>Namespace kaydı eşzamanlı bir değişiklikle çakıştı ve yeniden denemeler tükendi (Unavailable).</summary>
public sealed class NamespaceConflictException(string message) : Exception(message);

/// <summary>
/// Namespace kayıtları (Temporal: namespace registry). Tablo küçüktür: her düğüm hepsini okur ve
/// <see cref="RefreshInterval"/> boyunca bellekte tutar; bilinmeyen bir ad sorulunca beklemeden yeniden okur (realm başına
/// değil, tablo için en çok <see cref="MissRefreshInterval"/>'da bir), böylece başka düğümde yeni kaydedilen namespace
/// hemen kullanılabilir. Depo okunamazsa en çok <see cref="StaleLimit"/> eski liste kullanılır.
/// <para>
/// Kayıt zorunludur; yalnızca "default" ilk kullanımda kendiliğinden kaydedilir. <paramref name="autoRegister"/> açıksa
/// (geliştirme) bilinmeyen her ad ilk kullanımda kaydedilir. Görünürlük deposu yoksa (gömülü düğüm, testler) kayıtlar
/// bellekte tutulur ve her ad kabul edilir.
/// </para>
/// <para>
/// Silme (Temporal: DeleteNamespace): kayıt <c>&lt;ad&gt;-deleted-&lt;kimlik öneki&gt;</c> adını ve Deleted durumunu alır,
/// satır kalıcı durur (kimlik bir daha verilmez). Her düğümün listesi <see cref="DeleteGrace"/> içinde silmeyi görür; o
/// süre dolana kadar aynı ad yeniden kaydedilemez. Silinen bir namespace (default dahil) kendiliğinden yeniden açılmaz.
/// </para>
/// </summary>
/// <param name="protectedNames">
/// Silinemeyen namespace'ler (Temporal: worker.protectedNamespaces); verilmezse <see cref="DefaultProtected"/>.
/// </param>
/// <param name="deleteGrace">Silmenin her düğüme yayılma süresi; verilmezse <see cref="DefaultDeleteGrace"/>.</param>
public sealed class NamespaceRegistry(ICatalogStore? store, TimeProvider? time = null, bool autoRegister = false,
    IReadOnlyCollection<string>? protectedNames = null, TimeSpan? deleteGrace = null)
{
    public static readonly TimeSpan RefreshInterval = TimeSpan.FromSeconds(10);

    public static readonly TimeSpan MissRefreshInterval = TimeSpan.FromSeconds(1);

    public static readonly TimeSpan StaleLimit = TimeSpan.FromMinutes(1);

    /// <summary>Tek bir depo okumasının süre sınırı: takılan veritabanı istekleri sınırsız bekletmez.</summary>
    public static readonly TimeSpan LoadTimeout = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Silmenin her düğüme yayılma süresi: bir düğümün listesi en çok <see cref="StaleLimit"/> (+ okuma süresi) eski
    /// kalabilir; saat farkı için pay.
    /// </summary>
    public static readonly TimeSpan DefaultDeleteGrace = TimeSpan.FromSeconds(90);

    /// <summary>
    /// Yapılandırılabilen en kısa bekleme: <see cref="StaleLimit"/> + <see cref="LoadTimeout"/> + saat farkı payı. Daha
    /// kısası, eski listeli bir düğümün silinmiş adı temizlikten sonra eski kimliğe çevirip kayıt bırakmasına yol açar.
    /// </summary>
    public static readonly TimeSpan MinimumDeleteGrace = StaleLimit + LoadTimeout + TimeSpan.FromSeconds(5);

    /// <summary>Silmenin her düğüme yayılma süresi (bkz. <see cref="DefaultDeleteGrace"/>).</summary>
    public TimeSpan DeleteGrace { get; } = deleteGrace ?? DefaultDeleteGrace;

    /// <summary>
    /// Ayar verilmezse korunanlar: varsayılan namespace ve Temporal'ın iç namespace'i (Seyir'de kaydedilemez; listede
    /// olması açık yapılandırmayla aynı görünsün diye).
    /// </summary>
    public static readonly IReadOnlyList<string> DefaultProtected = [RealmNames.Default, RealmNames.System];

    private readonly HashSet<string> _protected = new(protectedNames ?? DefaultProtected, StringComparer.Ordinal);

    /// <summary>Temporal: system.namespaceMinRetentionLocal.</summary>
    public static readonly TimeSpan MinRetention = TimeSpan.FromHours(1);

    /// <summary>Kayıtta saklama süresi verilmezse.</summary>
    public static readonly TimeSpan DefaultRetention = TimeSpan.FromDays(3);

    public const int MaxNameLength = 255;

    private const int WriteAttempts = 5;

    private static readonly NamespaceState[] RegisteredOnly = [NamespaceState.Registered];
    private static readonly NamespaceState[] Usable = [NamespaceState.Registered, NamespaceState.Deprecated];

    private readonly TimeProvider _time = time ?? TimeProvider.System;
    private readonly Lock _sync = new();
    private volatile Snapshot? _snapshot;
    private Snapshot? _lastLoaded;
    private Task<Snapshot>? _loading;
    private long _generation;
    private long? _failedAt;

    /// <summary>Bellekteki liste: ada ve kimliğe göre.</summary>
    private sealed class Snapshot(IReadOnlyList<NamespaceRecord> records, long loadedAt)
    {
        public long LoadedAt { get; } = loadedAt;
        public Dictionary<string, NamespaceRecord> ByName { get; } = records.ToDictionary(r => r.Name, StringComparer.Ordinal);
        public Dictionary<RealmId, NamespaceRecord> ById { get; } = records.ToDictionary(r => r.Id);
        public IReadOnlyList<NamespaceRecord> All { get; } = records;
    }

    /// <summary>
    /// Realm'in saklama süresi, bellekteki listeden (depoya gitmez: run kapanırken yazı yolunda çağrılır). Liste henüz
    /// yüklenmediyse ya da realm bilinmiyorsa null: tahmin edilmez (varsayılan, daha uzun süreli bir namespace'in run'ını
    /// erken silerdi); silme alarmı süreyi ateşlendiğinde yeniden sorar.
    /// </summary>
    public TimeSpan? RetentionOf(RealmId id) =>
        (_snapshot ?? Volatile.Read(ref _lastLoaded))?.ById.GetValueOrDefault(id)?.Retention;

    private readonly ConcurrentDictionary<string, long> _forcedMisses = new(StringComparer.Ordinal);

    /// <summary>Bulunamayan ad için zorunlu yeniden okumaya izin var mı (ad başına sınırlı; uydurma adlar tabloyu dövmesin).</summary>
    private bool TakeForcedMiss(string name)
    {
        long now = _time.GetTimestamp();
        if (_forcedMisses.TryGetValue(name, out long last) && _time.GetElapsedTime(last, now) < MissRefreshInterval)
        {
            return false;
        }
        if (_forcedMisses.Count >= 10_000)
        {
            _forcedMisses.Clear();
        }
        _forcedMisses[name] = now;
        return true;
    }

    /// <summary>
    /// Ad kullanılabilir bir namespace'in mi (bellekteki listeden; depoya gitmez, metrik etiketi için). Liste henüz
    /// yüklenmediyse false; depo yoksa (her ad geçerli) true.
    /// </summary>
    public bool IsKnown(string name) =>
        store is null
        || ((_snapshot ?? Volatile.Read(ref _lastLoaded)) is { } snapshot && snapshot.ByName.TryGetValue(name, out var record)
            && record.State != NamespaceState.Deleted);

    /// <summary>
    /// Adın kaydı; kayıtsızsa kurallara göre kendiliğinden kaydedilir ya da <see cref="NamespaceNotFoundException"/>.
    /// <paramref name="startsWork"/>: yeni iş başlatan istek (Temporal: Start ve SignalWithStart yalnızca Registered'da).
    /// Bulunamayan ad tabloyu beklemeden yeniden okutur (<see cref="FindAsync(string, CancellationToken, bool)"/>);
    /// <paramref name="mustExist"/>: ad başka bir düğümde çözülmüştü (iletilmiş istek).
    /// </summary>
    public async ValueTask<NamespaceRecord> ResolveAsync(string name, bool startsWork, CancellationToken ct, bool mustExist = false)
    {
        ArgumentException.ThrowIfNullOrEmpty(name);
        var record = await FindAsync(name, ct, mustExist)
            ?? await AutoRegisterAsync(name, ct)
            ?? throw new NamespaceNotFoundException(name);
        var allowed = startsWork ? RegisteredOnly : Usable;
        if (!allowed.Contains(record.State))
        {
            // Temporal: silinmiş namespace (yeni adıyla) InvalidState; eski adı artık bulunmaz.
            throw new NamespaceInvalidStateException(name, record.State, allowed);
        }
        return record;
    }

    /// <summary>
    /// Adın kaydı (silinmişler eski adlarıyla bulunmaz); yoksa null. Bilinmeyen ad tabloyu beklemeden yeniden okutur: ad
    /// başına en çok <see cref="MissRefreshInterval"/>'da bir, <paramref name="mustExist"/> ise her zaman (depo az önce
    /// okunamadıysa art arda denenmez).
    /// </summary>
    public async ValueTask<NamespaceRecord?> FindAsync(string name, CancellationToken ct, bool mustExist = false)
    {
        var snapshot = await SnapshotAsync(ct);
        if (snapshot.ByName.TryGetValue(name, out var record))
        {
            return record;
        }
        if (store is null)
        {
            return null;
        }
        snapshot = await SnapshotAsync(ct, missRefresh: true, force: mustExist || TakeForcedMiss(name));
        return snapshot.ByName.GetValueOrDefault(name);
    }

    public async ValueTask<NamespaceRecord?> FindAsync(RealmId id, CancellationToken ct)
    {
        var snapshot = await SnapshotAsync(ct);
        if (snapshot.ById.TryGetValue(id, out var record) || store is null)
        {
            return record;
        }
        return (await SnapshotAsync(ct, missRefresh: true)).ById.GetValueOrDefault(id);
    }

    /// <summary>Bütün kayıtlar, ada göre (Temporal: ListNamespaces).</summary>
    public async ValueTask<IReadOnlyList<NamespaceRecord>> ListAsync(CancellationToken ct) =>
        [.. (await SnapshotAsync(ct)).All.OrderBy(r => r.Name, StringComparer.Ordinal)];

    /// <summary>
    /// Kaydeder (Temporal: RegisterNamespace). Kimlik addan türetilir; o kimlik daha önce kullanılmışsa (silinmiş bir
    /// namespace'in) rastgeledir.
    /// </summary>
    public async ValueTask<NamespaceRecord> RegisterAsync(string name, string description, string ownerEmail, TimeSpan? retention,
        IReadOnlyDictionary<string, string> data, CancellationToken ct)
    {
        ValidateName(name);
        var period = ValidateRetention(retention);
        for (int attempt = 0; attempt < WriteAttempts; attempt++)
        {
            var snapshot = await SnapshotAsync(ct, force: attempt > 0);
            if (snapshot.ByName.ContainsKey(name))
            {
                throw new NamespaceAlreadyExistsException(name);
            }
            if (RecentlyDeleted(snapshot, name))
            {
                throw new NamespaceRecentlyDeletedException(name); // eski listeli düğümler adı hâlâ eski kimliğe çevirebilir
            }
            var id = RealmNames.IdOf(name);
            if (snapshot.ById.ContainsKey(id))
            {
                id = new RealmId(Guid.CreateVersion7()); // eski kimlik silinmiş namespace'in verisine bağlı kalır
            }
            var now = _time.GetUtcNow();
            var record = new NamespaceRecord(id, name, NamespaceState.Registered, description, ownerEmail, period,
                new Dictionary<string, string>(data, StringComparer.Ordinal), 1, now, now);
            if (await InsertAsync(record, ct))
            {
                return record;
            }
        }
        throw new NamespaceConflictException("Namespace registration conflicted with a concurrent change; retry.");
    }

    /// <summary>
    /// Kaydı değiştirir (Temporal: UpdateNamespace, DeprecateNamespace); eşzamanlı değişiklikte güncel kayıtla yeniden
    /// dener. <paramref name="change"/> yeni kaydı döner (sürüm ve güncelleme zamanı burada atanır).
    /// </summary>
    public async ValueTask<NamespaceRecord> UpdateAsync(string name, Func<NamespaceRecord, NamespaceRecord> change, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(change);
        for (int attempt = 0; attempt < WriteAttempts; attempt++)
        {
            var snapshot = await SnapshotAsync(ct, force: attempt > 0);
            if (!snapshot.ByName.TryGetValue(name, out var current) || current.State == NamespaceState.Deleted)
            {
                throw new NamespaceNotFoundException(name);
            }
            var updated = change(current) with { Version = current.Version + 1, UpdatedAt = _time.GetUtcNow() };
            if (store is not { } db)
            {
                Replace(snapshot, updated);
                return updated;
            }
            if (await db.UpdateNamespaceAsync(updated, current.Version, ct))
            {
                Invalidate();
                return updated;
            }
        }
        throw new NamespaceConflictException("Namespace update conflicted with a concurrent change; retry.");
    }

    /// <summary>
    /// Siler (Temporal: DeleteNamespace): kayıt Deleted olur ve <c>&lt;ad&gt;-deleted-&lt;kimliğin ilk 5 karakteri&gt;</c>
    /// adını alır (ad çakışırsa önek uzar); eski ad <see cref="NamespaceRecord.FormerName"/>'de kalır. Run'lar ve diğer
    /// kayıtlar arka planda temizlenir. Zaten silinmişse kaydı değiştirmeden döner. Tam olarak ad ya da kimlik verilmeli.
    /// </summary>
    public async ValueTask<NamespaceRecord> DeleteAsync(string? name, RealmId? id, CancellationToken ct)
    {
        if (string.IsNullOrEmpty(name) == (id is null))
        {
            throw new NamespaceRequestException(id is null ? "namespace or namespace ID is required" : "only one of namespace or namespace ID must be set");
        }
        for (int attempt = 0; attempt < WriteAttempts; attempt++)
        {
            var snapshot = await SnapshotAsync(ct, force: attempt > 0);
            var current = id is { } byId ? snapshot.ById.GetValueOrDefault(byId) : snapshot.ByName.GetValueOrDefault(name!);
            if (current is null && attempt == 0 && store is not null)
            {
                snapshot = await SnapshotAsync(ct, missRefresh: true);
                current = id is { } again ? snapshot.ById.GetValueOrDefault(again) : snapshot.ByName.GetValueOrDefault(name!);
            }
            if (current is null)
            {
                throw new NamespaceRequestException($"namespace {name ?? id!.Value.Value.ToString()} is not found");
            }
            if (current.State == NamespaceState.Deleted)
            {
                return current;
            }
            if (_protected.Contains(current.Name))
            {
                throw new NamespaceProtectedException(current.Name);
            }
            string idText = current.Id.Value.ToString();
            string? newName = null;
            for (int length = 5; length <= idText.Length; length++)
            {
                string candidate = $"{current.Name}-deleted-{idText[..length]}";
                if (!snapshot.ByName.ContainsKey(candidate))
                {
                    newName = candidate;
                    break;
                }
            }
            var now = _time.GetUtcNow();
            var deleted = current with
            {
                Name = newName ?? $"{current.Name}-deleted-{Guid.CreateVersion7():N}",
                State = NamespaceState.Deleted,
                FormerName = current.Name,
                DeletedAt = now,
                Version = current.Version + 1,
                UpdatedAt = now,
            };
            if (await WriteAsync(snapshot, deleted, current.Version, ct))
            {
                return deleted;
            }
        }
        throw new NamespaceConflictException("Namespace deletion conflicted with a concurrent change; retry.");
    }

    /// <summary>Silinmiş ama kayıtları henüz temizlenmemiş namespace'ler (bellekteki listeden; depoya gitmez).</summary>
    public async ValueTask<IReadOnlyList<NamespaceRecord>> PendingDeletionsAsync(CancellationToken ct) =>
        [.. (await SnapshotAsync(ct)).All.Where(r => r.State == NamespaceState.Deleted && r.PurgedAt is null)];

    /// <summary>Silinen namespace'in bütün kayıtları temizlendi.</summary>
    public async ValueTask MarkPurgedAsync(RealmId id, CancellationToken ct)
    {
        for (int attempt = 0; attempt < WriteAttempts; attempt++)
        {
            var snapshot = await SnapshotAsync(ct, force: attempt > 0);
            if (!snapshot.ById.TryGetValue(id, out var current) || current.PurgedAt is not null)
            {
                return;
            }
            var now = _time.GetUtcNow();
            if (await WriteAsync(snapshot, current with { PurgedAt = now, Version = current.Version + 1, UpdatedAt = now }, current.Version, ct))
            {
                return;
            }
        }
        throw new NamespaceConflictException("Namespace update conflicted with a concurrent change; retry.");
    }

    /// <summary>Silme bekleme süresi doldu mu (temizliğin son adımı ve aynı adın yeniden kaydı için).</summary>
    public bool DeleteGraceElapsed(NamespaceRecord record)
    {
        ArgumentNullException.ThrowIfNull(record);
        return record.DeletedAt is { } at && _time.GetUtcNow() >= at + DeleteGrace;
    }

    private bool RecentlyDeleted(Snapshot snapshot, string name) =>
        snapshot.All.Any(r => r.State == NamespaceState.Deleted && r.FormerName == name && !DeleteGraceElapsed(r));

    /// <summary>İyimser yazı: depo yoksa bellekte değiştirir.</summary>
    private async ValueTask<bool> WriteAsync(Snapshot snapshot, NamespaceRecord updated, long expectedVersion, CancellationToken ct)
    {
        if (store is not { } db)
        {
            Replace(snapshot, updated);
            return true;
        }
        if (!await db.UpdateNamespaceAsync(updated, expectedVersion, ct))
        {
            return false;
        }
        Invalidate();
        return true;
    }

    /// <summary>Temporal: geçerli durum geçişleri (validateStateUpdate; silme yalnızca DeleteNamespace ile).</summary>
    public static void ValidateStateChange(NamespaceState from, NamespaceState to)
    {
        if (to == NamespaceState.Unspecified || to == from)
        {
            return;
        }
        if (from == NamespaceState.Registered && to == NamespaceState.Deprecated)
        {
            return;
        }
        throw new NamespaceRequestException("Invalid namespace state update.");
    }

    public static TimeSpan ValidateRetention(TimeSpan? retention)
    {
        if (retention is not { } period)
        {
            return DefaultRetention;
        }
        return period < MinRetention || period > TimeSpan.FromDays(100 * 365)
            ? throw new NamespaceRequestException("A valid retention period is not set on request.")
            : period;
    }

    private static void ValidateName(string name)
    {
        if (string.IsNullOrWhiteSpace(name))
        {
            throw new NamespaceRequestException("Namespace is not set on request.");
        }
        if (name.Length > MaxNameLength || name.Any(char.IsControl))
        {
            throw new NamespaceRequestException($"Namespace name '{name}' is not valid: it must be 1 to {MaxNameLength} characters without control characters.");
        }
        if (name == RealmNames.System)
        {
            throw new NamespaceRequestException($"Namespace name '{name}' is reserved.");
        }
    }

    /// <summary>
    /// Küme açılışında: "default" hiç kaydedilmemişse kaydedilir (Temporal: varsayılan namespace). Silinmişse yeniden
    /// açılmaz (kimliği silinmiş kaydındadır); kullanıcı isterse yeniden kaydeder.
    /// </summary>
    public async ValueTask EnsureDefaultAsync(CancellationToken ct)
    {
        if (await FindAsync(RealmNames.Default, ct) is null && !(await SnapshotAsync(ct)).ById.ContainsKey(RealmNames.IdOf(RealmNames.Default)))
        {
            try
            {
                await RegisterAsync(RealmNames.Default, "", "", null, new Dictionary<string, string>(), ct);
            }
            catch (NamespaceAlreadyExistsException)
            {
                // başka düğüm aynı anda kaydetti
            }
            catch (NamespaceRecentlyDeletedException)
            {
                // kısa süre önce silindi: bekleme süresinden sonra ilk kullanımda kaydedilir
            }
        }
    }

    /// <summary>Kayıtsız adı kurallar izin veriyorsa addan türetilmiş kimlikle kaydeder; izin vermiyorsa null.</summary>
    private async ValueTask<NamespaceRecord?> AutoRegisterAsync(string name, CancellationToken ct)
    {
        var id = RealmNames.IdOf(name);
        bool allowed = store is null || autoRegister || name == RealmNames.Default;
        if (!allowed || name.Length > MaxNameLength || name == RealmNames.System)
        {
            return null;
        }
        var snapshot = await SnapshotAsync(ct);
        if (snapshot.ById.ContainsKey(id))
        {
            // Kimlik silinmiş bir namespace'in: kendiliğinden yeniden kaydedilmez (Temporal gibi; "default" dahil, yoksa ona
            // bağlı işçiler sessizce yeni, boş bir namespace'e yazardı).
            return null;
        }
        var now = _time.GetUtcNow();
        var record = new NamespaceRecord(id, name, NamespaceState.Registered, "", "", DefaultRetention, new Dictionary<string, string>(), 1, now, now);
        if (await InsertAsync(record, ct))
        {
            return record;
        }
        return await FindAsync(name, ct); // başka düğüm aynı anda kaydetti
    }

    private async ValueTask<bool> InsertAsync(NamespaceRecord record, CancellationToken ct)
    {
        if (store is not { } db)
        {
            lock (_sync)
            {
                var snapshot = _snapshot ?? new Snapshot([], _time.GetTimestamp());
                if (snapshot.ByName.ContainsKey(record.Name) || snapshot.ById.ContainsKey(record.Id))
                {
                    return false;
                }
                _snapshot = new Snapshot([.. snapshot.All, record], snapshot.LoadedAt);
                return true;
            }
        }
        if (!await db.InsertNamespaceAsync(record, ct))
        {
            return false;
        }
        Invalidate();
        return true;
    }

    private void Replace(Snapshot snapshot, NamespaceRecord updated)
    {
        lock (_sync)
        {
            var latest = _snapshot ?? snapshot; // değişiklik sırasında eklenen kayıt kaybolmasın
            _snapshot = new Snapshot([.. latest.All.Where(r => r.Id != updated.Id), updated], latest.LoadedAt);
        }
    }

    private void Invalidate()
    {
        lock (_sync)
        {
            _generation++;
            _snapshot = null;
            _loading = null; // değişiklikten önce başlamış okuma yeni isteklere verilmez
        }
    }

    /// <summary>
    /// Bellekteki liste; süresi dolduysa (ya da <paramref name="force"/>; ya da <paramref name="missRefresh"/> ve son okuma
    /// <see cref="MissRefreshInterval"/>'dan eskiyse) depodan okunur. Eşzamanlı istekler aynı okumayı bekler. Süresi dolmuş
    /// ama <see cref="StaleLimit"/>'ten genç liste beklemeden verilir, yenileme arka planda sürer (Temporal'ın kaydı gibi);
    /// okuma kısa süre önce başarısız olduysa depo yeniden denenmez.
    /// </summary>
    private async ValueTask<Snapshot> SnapshotAsync(CancellationToken ct, bool missRefresh = false, bool force = false)
    {
        if (store is null)
        {
            return _snapshot ?? new Snapshot([], _time.GetTimestamp());
        }
        var current = _snapshot;
        bool usable = current is not null && _time.GetElapsedTime(current.LoadedAt) < StaleLimit;
        if (!force && current is not null && Fresh(current, missRefresh))
        {
            return current;
        }
        long? failedAt = _failedAt;
        if (usable && failedAt is { } at && _time.GetElapsedTime(at) < MissRefreshInterval)
        {
            return current!; // depo az önce okunamadı: eski listeyle devam, art arda denenmez
        }
        if (force)
        {
            // Süren okuma bu istekten (ör. başka düğümdeki kayıttan) önce başlamış olabilir: bitmesi beklenir, sonra
            // yeni bir okuma başlatılır.
            Task<Snapshot>? inflight;
            lock (_sync)
            {
                inflight = _loading;
            }
            if (inflight is not null)
            {
                await inflight.WaitAsync(ct);
            }
        }
        Task<Snapshot> load;
        lock (_sync)
        {
            load = _loading ??= LoadAsync();
        }
        if (!force && !missRefresh && usable)
        {
            return current!; // yenileme arka planda
        }
        return await load.WaitAsync(ct);
    }

    private async Task<Snapshot> LoadAsync()
    {
        await Task.Yield(); // _loading atanmadan bitmesin
        long generation;
        Snapshot? previous;
        lock (_sync)
        {
            generation = _generation;
            previous = _lastLoaded;
        }
        try
        {
            using var timeout = new CancellationTokenSource(LoadTimeout, _time);
            var records = await store!.ListNamespacesAsync(timeout.Token);
            var loaded = new Snapshot(records, _time.GetTimestamp());
            lock (_sync)
            {
                if (_generation == generation)
                {
                    _snapshot = loaded;
                    _lastLoaded = loaded;
                }
                _loading = null;
                _failedAt = null;
            }
            return loaded;
        }
        catch (Exception) when (previous is not null && _time.GetElapsedTime(previous.LoadedAt) < StaleLimit)
        {
            lock (_sync)
            {
                _loading = null;
                _failedAt = _time.GetTimestamp();
                // ReSharper disable once NonAtomicCompoundOperator // bütün yazmalar _sync altında
                _snapshot ??= previous; // geçersizleştirmeden sonra da eski liste kısa süre kullanılır
            }
            return previous; // depo geçici olarak okunamıyor: kısa süre eski listeyle devam
        }
        catch (Exception ex)
        {
            lock (_sync)
            {
                _loading = null;
                _failedAt = _time.GetTimestamp();
            }
            throw new NamespaceRegistryUnavailableException("Namespace registry is unavailable.", ex);
        }
    }

    private bool Fresh(Snapshot snapshot, bool missRefresh) =>
        _time.GetElapsedTime(snapshot.LoadedAt) < (missRefresh ? MissRefreshInterval : RefreshInterval);
}

/// <summary>Namespace verisinin (anahtar → değer) saklama biçimi: JSON nesnesi.</summary>
public static class NamespaceData
{
    public static string Encode(IReadOnlyDictionary<string, string> data)
    {
        ArgumentNullException.ThrowIfNull(data);
        var buffer = new System.Buffers.ArrayBufferWriter<byte>();
        using (var writer = new System.Text.Json.Utf8JsonWriter(buffer))
        {
            writer.WriteStartObject();
            foreach (var (key, value) in data.OrderBy(d => d.Key, StringComparer.Ordinal))
            {
                writer.WriteString(key, value);
            }
            writer.WriteEndObject();
        }
        return System.Text.Encoding.UTF8.GetString(buffer.WrittenSpan);
    }

    public static IReadOnlyDictionary<string, string> Decode(string json)
    {
        var data = new Dictionary<string, string>(StringComparer.Ordinal);
        if (string.IsNullOrEmpty(json))
        {
            return data;
        }
        using var doc = System.Text.Json.JsonDocument.Parse(json);
        foreach (var property in doc.RootElement.EnumerateObject())
        {
            data[property.Name] = property.Value.GetString() ?? "";
        }
        return data;
    }
}
