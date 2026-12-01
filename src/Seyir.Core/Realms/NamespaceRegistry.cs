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

/// <summary>Namespace kaydı küme yükseltmesi bitmeden değiştirilemez (FailedPrecondition).</summary>
public sealed class NamespaceUnavailableException(string message) : Exception(message);

/// <summary>Namespace kayıtları depodan okunamıyor ve eski liste de yok (Unavailable).</summary>
public sealed class NamespaceRegistryUnavailableException(string message, Exception inner) : Exception(message, inner);

/// <summary>Namespace kaydı eşzamanlı bir değişiklikle çakıştı ve yeniden denemeler tükendi (Unavailable).</summary>
public sealed class NamespaceConflictException(string message) : Exception(message);

/// <summary>
/// Namespace kayıtları (Temporal: namespace registry). Tablo küçüktür: her düğüm hepsini okur ve
/// <see cref="RefreshInterval"/> boyunca bellekte tutar; bilinmeyen bir ad sorulunca beklemeden yeniden okur (realm başına
/// değil, tablo için en çok <see cref="MissRefreshInterval"/>'da bir), böylece başka düğümde yeni kaydedilen namespace
/// hemen kullanılabilir. Depo okunamazsa en çok <see cref="StaleLimit"/> eski liste kullanılır.
/// <para>
/// Kayıt zorunluluğu: <paramref name="enforce"/> doğru değilken (küme Faz 4 biçimine ve namespace tablosuna geçmeden
/// önce Faz 3 düğümleri her adı kabul eder; tablo henüz olmayabilir) depo kullanılmaz: kayıtlar bellekte tutulur ve her ad
/// kabul edilir. Görünürlük deposu yoksa (gömülü düğüm, testler) de öyle. Zorunluyken <paramref name="autoRegister"/>
/// açıksa bilinmeyen ad ilk kullanımda kaydedilir; kapalıyken de "default" ile görünürlük kaydı olan bir realm'in adı (kayıt
/// zorunlu olmadan önce kullanılmış namespace) kendiliğinden kaydedilir; addan türetilen kimlik eski veriyi yeniden bağlar.
/// </para>
/// </summary>
public sealed class NamespaceRegistry(ICatalogStore? store, TimeProvider? time = null, Func<bool>? enforce = null, bool autoRegister = false)
{
    public static readonly TimeSpan RefreshInterval = TimeSpan.FromSeconds(10);

    public static readonly TimeSpan MissRefreshInterval = TimeSpan.FromSeconds(1);

    public static readonly TimeSpan StaleLimit = TimeSpan.FromMinutes(1);

    /// <summary>Tek bir depo okumasının süre sınırı: takılan veritabanı istekleri sınırsız bekletmez.</summary>
    public static readonly TimeSpan LoadTimeout = TimeSpan.FromSeconds(5);

    private const int MaxMissingNames = 10_000;

    /// <summary>Temporal: system.namespaceMinRetentionLocal.</summary>
    public static readonly TimeSpan MinRetention = TimeSpan.FromHours(1);

    /// <summary>Kayıtta saklama süresi verilmezse.</summary>
    public static readonly TimeSpan DefaultRetention = TimeSpan.FromDays(3);

    public const int MaxNameLength = 255;

    private const int WriteAttempts = 5;

    private static readonly NamespaceState[] RegisteredOnly = [NamespaceState.Registered];
    private static readonly NamespaceState[] Usable = [NamespaceState.Registered, NamespaceState.Deprecated];

    private readonly TimeProvider _time = time ?? TimeProvider.System;
    private readonly Func<bool> _enforce = enforce ?? (static () => true);
    private readonly Lock _sync = new();
    private volatile Snapshot? _snapshot;
    private Snapshot? _lastLoaded;
    private Task<Snapshot>? _loading;
    private long _generation;
    private long? _failedAt;

    /// <summary>
    /// Kısa süre önce bulunamamış (kayıtsız, görünürlük kaydı da olmayan) adlar: yanlış yapılandırılmış istemci her istekte
    /// depoya gitmesin. Kayıt değişince temizlenir.
    /// </summary>
    private readonly System.Collections.Concurrent.ConcurrentDictionary<string, long> _missing = new(StringComparer.Ordinal);

    /// <summary>Kayıtların okunduğu depo; zorunluluk yokken (ya da depo yoksa) null: kayıtlar bellekte.</summary>
    private ICatalogStore? Store => store is not null && _enforce() ? store : null;

    /// <summary>Bellekteki liste: ada ve kimliğe göre. <paramref name="fromStore"/>: depodan okundu (yoksa bellek kayıtları).</summary>
    private sealed class Snapshot(IReadOnlyList<NamespaceRecord> records, long loadedAt, bool fromStore)
    {
        public long LoadedAt { get; } = loadedAt;
        public bool FromStore { get; } = fromStore;
        public Dictionary<string, NamespaceRecord> ByName { get; } = records.ToDictionary(r => r.Name, StringComparer.Ordinal);
        public Dictionary<RealmId, NamespaceRecord> ById { get; } = records.ToDictionary(r => r.Id);
        public IReadOnlyList<NamespaceRecord> All { get; } = records;
    }

    /// <summary>
    /// Adın kaydı; kayıtsızsa kurallara göre kendiliğinden kaydedilir ya da <see cref="NamespaceNotFoundException"/>.
    /// <paramref name="startsWork"/>: yeni iş başlatan istek (Temporal: Start ve SignalWithStart yalnızca Registered'da).
    /// </summary>
    public async ValueTask<NamespaceRecord> ResolveAsync(string name, bool startsWork, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrEmpty(name);
        var record = await FindAsync(name, ct) ?? await AutoRegisterAsync(name, ct) ?? throw new NamespaceNotFoundException(name);
        var allowed = startsWork ? RegisteredOnly : Usable;
        if (!allowed.Contains(record.State))
        {
            throw record.State == NamespaceState.Deleted
                ? new NamespaceNotFoundException(name)
                : new NamespaceInvalidStateException(name, record.State, allowed);
        }
        return record;
    }

    /// <summary>Adın kaydı (silinmişler eski adlarıyla bulunmaz); yoksa null. Bilinmeyen ad tabloyu erken tazeler.</summary>
    public async ValueTask<NamespaceRecord?> FindAsync(string name, CancellationToken ct)
    {
        var snapshot = await SnapshotAsync(ct);
        if (snapshot.ByName.TryGetValue(name, out var record))
        {
            return record;
        }
        if (Store is null)
        {
            return null;
        }
        snapshot = await SnapshotAsync(ct, missRefresh: true);
        return snapshot.ByName.GetValueOrDefault(name);
    }

    public async ValueTask<NamespaceRecord?> FindAsync(RealmId id, CancellationToken ct)
    {
        var snapshot = await SnapshotAsync(ct);
        if (snapshot.ById.TryGetValue(id, out var record) || Store is null)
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
        RequireWritable();
        ValidateName(name);
        var period = ValidateRetention(retention);
        for (int attempt = 0; attempt < WriteAttempts; attempt++)
        {
            var snapshot = await SnapshotAsync(ct, force: attempt > 0);
            if (snapshot.ByName.ContainsKey(name))
            {
                throw new NamespaceAlreadyExistsException(name);
            }
            var id = RealmNames.IdOf(name);
            if (snapshot.ById.ContainsKey(id))
            {
                id = new RealmId(Guid.NewGuid()); // eski kimlik silinmiş namespace'in verisine bağlı kalır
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
        RequireWritable();
        for (int attempt = 0; attempt < WriteAttempts; attempt++)
        {
            var snapshot = await SnapshotAsync(ct, force: attempt > 0);
            if (!snapshot.ByName.TryGetValue(name, out var current) || current.State == NamespaceState.Deleted)
            {
                throw new NamespaceNotFoundException(name);
            }
            var updated = change(current) with { Version = current.Version + 1, UpdatedAt = _time.GetUtcNow() };
            if (Store is not { } db)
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
    }

    /// <summary>
    /// Depo varken zorunluluktan önce kayıt değiştirilemez: bellekteki kayıt kaybolur ve başka düğümler görmez (tablo henüz
    /// olmayabilir).
    /// </summary>
    private void RequireWritable()
    {
        if (store is not null && !_enforce())
        {
            throw new NamespaceUnavailableException("Namespace registration is unavailable until every node in the cluster is upgraded.");
        }
    }

    /// <summary>
    /// Küme açılışında: "default" kayıtlı değilse kaydedilir (Temporal: varsayılan namespace). Zorunluluktan önce gerekmez:
    /// her ad kabul edilir ve zorunluluk gelince "default" ilk kullanımda kaydedilir.
    /// </summary>
    public async ValueTask EnsureDefaultAsync(CancellationToken ct)
    {
        if (store is not null && !_enforce())
        {
            return;
        }
        if (await FindAsync(RealmNames.Default, ct) is null)
        {
            try
            {
                await RegisterAsync(RealmNames.Default, "", "", null, new Dictionary<string, string>(), ct);
            }
            catch (NamespaceAlreadyExistsException)
            {
                // başka düğüm aynı anda kaydetti
            }
        }
    }

    /// <summary>Kayıtsız adı kurallar izin veriyorsa addan türetilmiş kimlikle kaydeder; izin vermiyorsa null.</summary>
    private async ValueTask<NamespaceRecord?> AutoRegisterAsync(string name, CancellationToken ct)
    {
        var id = RealmNames.IdOf(name);
        var db = Store;
        if (db is not null && _missing.TryGetValue(name, out long missedAt) && _time.GetElapsedTime(missedAt) < MissRefreshInterval)
        {
            return null;
        }
        bool allowed = db is null || autoRegister || name == RealmNames.Default || await db.HasExecutionsAsync(id, ct);
        if (!allowed || name.Length > MaxNameLength)
        {
            if (_missing.Count >= MaxMissingNames)
            {
                _missing.Clear();
            }
            _missing[name] = _time.GetTimestamp();
            return null;
        }
        var snapshot = await SnapshotAsync(ct);
        if (snapshot.ById.ContainsKey(id))
        {
            return null; // kimlik silinmiş bir namespace'in: kendiliğinden yeniden kaydedilmez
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
        if (Store is not { } db)
        {
            lock (_sync)
            {
                var snapshot = _snapshot is { FromStore: false } memory ? memory : new Snapshot([], _time.GetTimestamp(), fromStore: false);
                if (snapshot.ByName.ContainsKey(record.Name) || snapshot.ById.ContainsKey(record.Id))
                {
                    return false;
                }
                _snapshot = new Snapshot([.. snapshot.All, record], snapshot.LoadedAt, fromStore: false);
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
            _snapshot = new Snapshot([.. latest.All.Where(r => r.Id != updated.Id), updated], latest.LoadedAt, latest.FromStore);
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
        _missing.Clear();
    }

    /// <summary>
    /// Bellekteki liste; süresi dolduysa (ya da <paramref name="force"/>; ya da <paramref name="missRefresh"/> ve son okuma
    /// <see cref="MissRefreshInterval"/>'dan eskiyse) depodan okunur. Eşzamanlı istekler aynı okumayı bekler. Süresi dolmuş
    /// ama <see cref="StaleLimit"/>'ten genç liste beklemeden verilir, yenileme arka planda sürer (Temporal'ın kaydı gibi);
    /// okuma kısa süre önce başarısız olduysa depo yeniden denenmez.
    /// </summary>
    private async ValueTask<Snapshot> SnapshotAsync(CancellationToken ct, bool missRefresh = false, bool force = false)
    {
        if (Store is null)
        {
            return _snapshot is { FromStore: false } memory ? memory : new Snapshot([], _time.GetTimestamp(), fromStore: false);
        }
        // Bellek kayıtları (zorunluluktan önce) depoya geçişte atılır.
        var current = _snapshot is { FromStore: true } loaded ? loaded : null;
        bool usable = current is not null && _time.GetElapsedTime(current.LoadedAt) < StaleLimit;
        if (!force && current is not null && Fresh(current, missRefresh))
        {
            return current;
        }
        long? failedAt = _failedAt;
        if (!force && usable && failedAt is { } at && _time.GetElapsedTime(at) < MissRefreshInterval)
        {
            return current!; // depo az önce okunamadı: eski listeyle devam, art arda denenmez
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
            var loaded = new Snapshot(records, _time.GetTimestamp(), fromStore: true);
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
