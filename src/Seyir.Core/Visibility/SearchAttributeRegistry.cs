using System.Collections.Concurrent;
using Seyir.Core.Ports;

namespace Seyir.Core.Visibility;

/// <summary>Search attribute kaydı yapılamadı; <see cref="Exception.Message"/> Temporal'ın InvalidArgument mesajı.</summary>
public sealed class SearchAttributeRegistrationException(string message, bool unavailable = false) : Exception(message)
{
    /// <summary>Eşzamanlı kayıtla çakışma sürdü (Temporal: errRaceConditionAddingSearchAttributes, Unavailable).</summary>
    public bool Unavailable { get; } = unavailable;
}

/// <summary>
/// Realm'lerin search attribute şemaları (Temporal: namespace önbelleğindeki takma ad eşlemesi). Şema görünürlük
/// deposundan okunur ve <see cref="RefreshInterval"/> boyunca bellekte tutulur: kaydı yapan düğüm hemen, öbürleri en çok
/// bu süre sonra görür. Şemada olmayan bir ad sorulursa (başka düğümde yeni kaydedilmiş olabilir) şema beklemeden
/// yeniden okunur; realm başına en çok <see cref="MissRefreshInterval"/>'da bir. Depo okunamazsa en çok
/// <see cref="StaleLimit"/> eski şema kullanılır. Görünürlük deposu yoksa şema boştur ve kayıt yapılamaz.
/// </summary>
public sealed class SearchAttributeRegistry(ICatalogStore? store, TimeProvider? time = null)
{
    public static readonly TimeSpan RefreshInterval = TimeSpan.FromSeconds(10);

    public static readonly TimeSpan MissRefreshInterval = TimeSpan.FromSeconds(1);

    public static readonly TimeSpan StaleLimit = TimeSpan.FromMinutes(1);

    /// <summary>Önbellekteki realm sayısı sınırı (doğrulanmayan namespace adları belleği büyütmesin).</summary>
    public const int MaxCachedRealms = 10_000;

    private const int AddAttempts = 5;

    private readonly TimeProvider _time = time ?? TimeProvider.System;
    private readonly ConcurrentDictionary<RealmId, Entry> _cache = new();
    private readonly ConcurrentDictionary<RealmId, long> _generations = new();
    private readonly Lock _sync = new();

    private sealed record Entry(SearchAttributeSchema Schema, long LoadedAt);

    public async ValueTask<SearchAttributeSchema> GetAsync(RealmId realm, CancellationToken ct)
    {
        if (store is null)
        {
            return SearchAttributeSchema.Empty;
        }
        if (_cache.TryGetValue(realm, out var cached) && _time.GetElapsedTime(cached.LoadedAt) < RefreshInterval)
        {
            return cached.Schema;
        }
        return await LoadAsync(realm, cached, ct);
    }

    /// <summary>
    /// <see cref="GetAsync(RealmId, CancellationToken)"/>; şema <paramref name="names"/>'ten birini tanımıyorsa (başka
    /// düğümde yeni kaydedilmiş olabilir) önbellek beklenmeden yeniden okunur. <paramref name="force"/>: adlar başka bir
    /// düğümde doğrulanmıştı (iletilmiş istek); son okuma ne kadar yeni olursa olsun yeniden okunur.
    /// </summary>
    public async ValueTask<SearchAttributeSchema> GetAsync(RealmId realm, IEnumerable<string> names, CancellationToken ct, bool force = false)
    {
        ArgumentNullException.ThrowIfNull(names);
        var schema = await GetAsync(realm, ct);
        if (store is null || names.All(schema.Defines))
        {
            return schema;
        }
        if (force)
        {
            _cache.TryGetValue(realm, out var cached);
            return await LoadAsync(realm, cached, ct);
        }
        return await RefreshAsync(realm, ct);
    }

    /// <summary>Şemayı yeniden okur; son okuma <see cref="MissRefreshInterval"/>'dan yeniyse önbellektekini döner.</summary>
    public async ValueTask<SearchAttributeSchema> RefreshAsync(RealmId realm, CancellationToken ct)
    {
        if (store is null)
        {
            return SearchAttributeSchema.Empty;
        }
        if (_cache.TryGetValue(realm, out var cached) && _time.GetElapsedTime(cached.LoadedAt) < MissRefreshInterval)
        {
            return cached.Schema;
        }
        return await LoadAsync(realm, cached, ct);
    }

    private async ValueTask<SearchAttributeSchema> LoadAsync(RealmId realm, Entry? cached, CancellationToken ct)
    {
        long generation;
        lock (_sync)
        {
            generation = _generations.GetValueOrDefault(realm);
        }
        IReadOnlyList<SearchAttributeAlias> aliases;
        try
        {
            aliases = await store!.ListSearchAttributesAsync(realm, ct);
        }
        catch (Exception) when (!ct.IsCancellationRequested && cached is not null && _time.GetElapsedTime(cached.LoadedAt) < StaleLimit)
        {
            return cached.Schema; // depo geçici olarak okunamıyor: kısa süre eski şemayla devam
        }
        var schema = new SearchAttributeSchema(aliases);
        lock (_sync)
        {
            // Okuma sürerken bu düğümde kayıt değiştiyse eski liste önbelleğe yazılmaz (kaydı yapan düğüm hemen görsün).
            if (_generations.GetValueOrDefault(realm) == generation)
            {
                if (_cache.Count >= MaxCachedRealms && !_cache.ContainsKey(realm))
                {
                    _cache.Clear();
                }
                _cache[realm] = new Entry(schema, _time.GetTimestamp());
            }
        }
        return schema;
    }

    private void Invalidate(RealmId realm)
    {
        lock (_sync)
        {
            _generations.AddOrUpdate(realm, 1, static (_, g) => g + 1);
            _cache.TryRemove(realm, out _);
        }
    }

    /// <summary>
    /// Attribute'ları kaydeder: her birine tipinin ilk boş ayrılmış sütunu verilir (Temporal: addSearchAttributesSQL).
    /// Aynı ad ve tiple kayıtlı olan atlanır; aynı ad başka tiple kayıtlıysa reddedilir (sessizce geçseydi sonraki
    /// başlatmalar tip hatası alırdı). Kaldırılmış ve değerleri henüz temizlenmemiş sütunlar başka attribute'a verilmez;
    /// aynı ad ve tiple yeniden eklenen attribute kendi sütununu geri alır. Eşzamanlı kayıtla çakışırsa eşleme yeniden
    /// okunup denenir.
    /// </summary>
    public async ValueTask AddAsync(RealmId realm, IReadOnlyDictionary<string, CatalogValueType> attributes, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(attributes);
        if (store is null)
        {
            throw new SearchAttributeRegistrationException("Search attributes require a visibility store.");
        }
        foreach (string name in attributes.Keys)
        {
            if (SearchAttributeSchema.IsReserved(name))
            {
                throw new SearchAttributeRegistrationException($"Search attribute {name} is reserved by system.");
            }
        }
        for (int attempt = 0; attempt < AddAttempts; attempt++)
        {
            var current = await store.ListSearchAttributesAsync(realm, ct);
            var scrubbing = (await store.ListSearchAttributeScrubsAsync(ct)).Where(s => s.Realm == realm).ToList();
            var used = current.Select(a => a.Column).Concat(scrubbing.Select(s => s.Column)).ToHashSet(StringComparer.Ordinal);
            var names = current.ToDictionary(a => a.Name, a => a.Type, StringComparer.Ordinal);
            var added = new List<SearchAttributeAlias>();
            foreach (var (name, type) in attributes.OrderBy(a => a.Key, StringComparer.Ordinal))
            {
                if (names.TryGetValue(name, out var existing))
                {
                    if (existing != type)
                    {
                        throw new SearchAttributeRegistrationException(
                            $"Search attribute {name} is already registered with type {existing}; it cannot be registered as {type}.");
                    }
                    continue; // Temporal: zaten kayıtlıysa atlanır
                }
                // Kaldırılıp aynı ad ve tiple yeniden eklenen: temizlenmekte olan sütunu geri alır (kayıt işareti siler).
                if (scrubbing.FirstOrDefault(s => s.Name == name && s.Type == type) is { } reclaimed)
                {
                    added.Add(new SearchAttributeAlias(name, reclaimed.Column, type));
                    continue;
                }
                var free = VisibilityQueries.PreallocatedColumns.Values
                    .Where(c => c.Type == type && !used.Contains(c.Name))
                    .OrderBy(c => c.Name, StringComparer.Ordinal)
                    .FirstOrDefault();
                if (free is null)
                {
                    int total = VisibilityQueries.PreallocatedColumns.Values.Count(c => c.Type == type);
                    throw new SearchAttributeRegistrationException(
                        $"Unable to create search attributes: cannot have more than {total} search attribute of type {type}.");
                }
                used.Add(free.Name);
                added.Add(new SearchAttributeAlias(name, free.Name, type));
            }
            if (added.Count == 0 || await store.AddSearchAttributesAsync(realm, added, ct))
            {
                Invalidate(realm);
                return;
            }
        }
        throw new SearchAttributeRegistrationException("Generated search attributes mapping unavailable.", unavailable: true);
    }

    /// <summary>
    /// Kayıtları siler (Temporal: removeSearchAttributesSQL): sistem ve önceden tanımlı adlar reddedilir, kayıtlı olmayan
    /// adlar sessizce geçilir. Sütun, değerleri arka planda görünürlük kayıtlarından silinene kadar yeniden verilmez
    /// (Temporal SQL'de hemen verilir ve eski değerler yeni takma adın sorgularına karışır).
    /// </summary>
    public async ValueTask RemoveAsync(RealmId realm, IReadOnlyCollection<string> names, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(names);
        if (store is null)
        {
            throw new SearchAttributeRegistrationException("Search attributes require a visibility store.");
        }
        var reserved = names.Where(SearchAttributeSchema.IsReserved).Order(StringComparer.Ordinal).ToList();
        if (reserved.Count > 0)
        {
            throw new SearchAttributeRegistrationException($"Unable to remove non-custom search attributes: [{string.Join(" ", reserved)}].");
        }
        await store.RemoveSearchAttributesAsync(realm, names, ct);
        Invalidate(realm);
    }
}
