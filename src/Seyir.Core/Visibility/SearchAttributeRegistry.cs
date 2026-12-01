using System.Collections.Concurrent;
using Seyir.Core.Ports;

namespace Seyir.Core.Visibility;

/// <summary>Search attribute kaydı yapılamadı; <see cref="Message"/> Temporal'ın InvalidArgument mesajı.</summary>
public sealed class SearchAttributeRegistrationException(string message, bool unavailable = false) : Exception(message)
{
    /// <summary>Eşzamanlı kayıtla çakışma sürdü (Temporal: errRaceConditionAddingSearchAttributes, Unavailable).</summary>
    public bool Unavailable { get; } = unavailable;
}

/// <summary>
/// Realm'lerin search attribute şemaları (Temporal: namespace önbelleğindeki takma ad eşlemesi). Şema görünürlük
/// deposundan okunur ve <see cref="RefreshInterval"/> boyunca bellekte tutulur: kaydı yapan düğüm hemen, öbürleri en çok
/// bu süre sonra görür. Görünürlük deposu yoksa şema boştur ve kayıt yapılamaz.
/// </summary>
public sealed class SearchAttributeRegistry(ICatalogStore? store, TimeProvider? time = null)
{
    public static readonly TimeSpan RefreshInterval = TimeSpan.FromSeconds(10);

    private const int AddAttempts = 5;

    private readonly TimeProvider _time = time ?? TimeProvider.System;
    private readonly ConcurrentDictionary<RealmId, (SearchAttributeSchema Schema, long LoadedAt)> _cache = new();

    public async ValueTask<SearchAttributeSchema> GetAsync(RealmId realm, CancellationToken ct)
    {
        if (store is null)
        {
            return SearchAttributeSchema.Empty;
        }
        long now = _time.GetTimestamp();
        if (_cache.TryGetValue(realm, out var cached) && _time.GetElapsedTime(cached.LoadedAt, now) < RefreshInterval)
        {
            return cached.Schema;
        }
        var schema = new SearchAttributeSchema(await store.ListSearchAttributesAsync(realm, ct));
        _cache[realm] = (schema, now);
        return schema;
    }

    /// <summary>
    /// Attribute'ları kaydeder: her birine tipinin ilk boş ayrılmış sütunu verilir (Temporal: addSearchAttributesSQL).
    /// Aynı adla kayıtlı olan atlanır. Eşzamanlı kayıtla çakışırsa eşleme yeniden okunup denenir.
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
            var used = current.Select(a => a.Column).ToHashSet(StringComparer.Ordinal);
            var names = current.Select(a => a.Name).ToHashSet(StringComparer.Ordinal);
            var added = new List<SearchAttributeAlias>();
            foreach (var (name, type) in attributes.OrderBy(a => a.Key, StringComparer.Ordinal))
            {
                if (names.Contains(name))
                {
                    continue; // Temporal: zaten kayıtlıysa atlanır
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
                _cache.TryRemove(realm, out _);
                return;
            }
        }
        throw new SearchAttributeRegistrationException("Generated search attributes mapping unavailable.", unavailable: true);
    }

    /// <summary>Kayıtları siler (Temporal: removeSearchAttributesSQL); sütun hemen yeniden verilebilir.</summary>
    public async ValueTask RemoveAsync(RealmId realm, IReadOnlyCollection<string> names, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(names);
        if (store is null)
        {
            throw new SearchAttributeRegistrationException("Search attributes require a visibility store.");
        }
        var current = (await store.ListSearchAttributesAsync(realm, ct)).Select(a => a.Name).ToHashSet(StringComparer.Ordinal);
        foreach (string name in names)
        {
            if (!current.Contains(name))
            {
                throw new SearchAttributeRegistrationException($"Search attribute {name} doesn't exist.");
            }
        }
        await store.RemoveSearchAttributesAsync(realm, names, ct);
        _cache.TryRemove(realm, out _);
    }
}
