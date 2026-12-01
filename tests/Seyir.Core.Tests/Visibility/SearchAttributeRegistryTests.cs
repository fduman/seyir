using Microsoft.Extensions.Time.Testing;
using Seyir.Core.Ports;
using Seyir.Core.Visibility;

namespace Seyir.Core.Tests.Visibility;

/// <summary>Şema önbelleği: tazeleme, bilinmeyen adda erken okuma, kendi kaydını hemen görme, sütun ayırma.</summary>
public sealed class SearchAttributeRegistryTests
{
    private static readonly RealmId Realm = new(Guid.Parse("5e5e5e5e-0000-4000-8000-000000000001"));
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    /// <summary>Yalnızca search attribute tablosunu taklit eden depo; okuma sayısını ve okuma sırasındaki kancayı tutar.</summary>
    private sealed class FakeStore : ICatalogStore
    {
        public List<SearchAttributeAlias> Rows { get; } = [];
        public int Reads { get; private set; }
        public Func<Task>? DuringRead { get; set; }
        public bool Fail { get; set; }

        public async ValueTask<IReadOnlyList<SearchAttributeAlias>> ListSearchAttributesAsync(RealmId realm, CancellationToken ct)
        {
            Reads++;
            if (Fail)
            {
                throw new InvalidOperationException("db down");
            }
            var snapshot = Rows.ToList();
            if (DuringRead is { } hook)
            {
                DuringRead = null;
                await hook();
            }
            return snapshot;
        }

        public ValueTask<bool> AddSearchAttributesAsync(RealmId realm, IReadOnlyList<SearchAttributeAlias> aliases, CancellationToken ct)
        {
            if (aliases.Any(a => Rows.Any(r => r.Name == a.Name || r.Column == a.Column)))
            {
                return ValueTask.FromResult(false);
            }
            Rows.AddRange(aliases);
            Scrubs.RemoveAll(s => aliases.Any(a => a.Column == s.Column));
            return ValueTask.FromResult(true);
        }

        public List<SearchAttributeScrub> Scrubs { get; } = [];

        public ValueTask RemoveSearchAttributesAsync(RealmId realm, IReadOnlyCollection<string> names, CancellationToken ct)
        {
            Scrubs.AddRange(Rows.Where(r => names.Contains(r.Name)).Select(r => new SearchAttributeScrub(realm, r.Column, r.Name, r.Type, DateTimeOffset.UnixEpoch)));
            Rows.RemoveAll(r => names.Contains(r.Name));
            return ValueTask.CompletedTask;
        }

        public ValueTask<IReadOnlyList<SearchAttributeScrub>> ListSearchAttributeScrubsAsync(CancellationToken ct) =>
            ValueTask.FromResult<IReadOnlyList<SearchAttributeScrub>>([.. Scrubs]);

        public ValueTask<int> ScrubSearchAttributeColumnAsync(RealmId realm, string column, int limit, TimeSpan settle, CancellationToken ct)
        {
            Scrubs.RemoveAll(s => s.Realm == realm && s.Column == column);
            return ValueTask.FromResult(0);
        }

        public ValueTask UpsertAsync(CatalogEntry entry, CancellationToken ct) => throw new NotSupportedException();
        public ValueTask<CatalogPage> ListAsync(CatalogListRequest request, CancellationToken ct) => throw new NotSupportedException();
        public ValueTask MarkCellPurgedAsync(RealmId realm, CellId cell, CancellationToken ct) => throw new NotSupportedException();
        public ValueTask<int> CountPurgedCellsAsync(RealmId realm, CancellationToken ct) => throw new NotSupportedException();
        public ValueTask<int> DeleteRealmVisibilityAsync(RealmId realm, int limit, CancellationToken ct) => throw new NotSupportedException();
        public ValueTask DeleteExecutionAsync(RealmId realm, Guid runId, CancellationToken ct) => throw new NotSupportedException();
        public ValueTask<CatalogCount> CountAsync(CatalogCountRequest request, CancellationToken ct) => throw new NotSupportedException();
        public ValueTask<IReadOnlyList<NamespaceRecord>> ListNamespacesAsync(CancellationToken ct) => throw new NotSupportedException();
        public ValueTask<bool> InsertNamespaceAsync(NamespaceRecord record, CancellationToken ct) => throw new NotSupportedException();
        public ValueTask<bool> UpdateNamespaceAsync(NamespaceRecord record, long expectedVersion, CancellationToken ct) => throw new NotSupportedException();
    }

    [Fact]
    public async Task Schemas_are_cached_and_refreshed_early_for_unknown_names()
    {
        var store = new FakeStore();
        var time = new FakeTimeProvider();
        var registry = new SearchAttributeRegistry(store, time);
        Assert.Empty((await registry.GetAsync(Realm, Ct)).Aliases);
        Assert.Empty((await registry.GetAsync(Realm, Ct)).Aliases);
        Assert.Equal(1, store.Reads);

        // Başka düğümde kayıt: önbellek süresi dolmadan bilinmeyen ad sorulunca yeniden okunur (saniyede en çok bir kez).
        store.Rows.Add(new SearchAttributeAlias("CustomerId", "Keyword01", CatalogValueType.Keyword));
        Assert.False((await registry.GetAsync(Realm, ["CustomerId"], Ct)).Defines("CustomerId"));
        Assert.Equal(1, store.Reads);
        time.Advance(SearchAttributeRegistry.MissRefreshInterval);
        Assert.True((await registry.GetAsync(Realm, ["CustomerId"], Ct)).Defines("CustomerId"));
        Assert.Equal(2, store.Reads);
        Assert.False((await registry.GetAsync(Realm, ["Nope"], Ct)).Defines("Nope"));
        Assert.Equal(2, store.Reads);

        // Depo okunamazsa kısa süre eski şema kullanılır, sonra hata yüzeye çıkar.
        store.Fail = true;
        time.Advance(SearchAttributeRegistry.RefreshInterval);
        Assert.True((await registry.GetAsync(Realm, Ct)).Defines("CustomerId"));
        time.Advance(SearchAttributeRegistry.StaleLimit);
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await registry.GetAsync(Realm, Ct));
    }

    [Fact]
    public async Task A_stale_read_racing_a_registration_does_not_hide_it()
    {
        var store = new FakeStore();
        var registry = new SearchAttributeRegistry(store, new FakeTimeProvider());
        // Okuma eski listeyi aldıktan sonra bu düğümde kayıt yapılır; eski liste önbelleğe yazılmamalı.
        store.DuringRead = async () => await registry.AddAsync(Realm, new Dictionary<string, CatalogValueType> { ["Amount"] = CatalogValueType.Int }, Ct);
        Assert.False((await registry.GetAsync(Realm, Ct)).Defines("Amount"));
        Assert.True((await registry.GetAsync(Realm, Ct)).Defines("Amount"));
    }

    [Fact]
    public async Task Columns_are_allocated_per_type_and_reused_after_removal()
    {
        var store = new FakeStore();
        var registry = new SearchAttributeRegistry(store, new FakeTimeProvider());
        await registry.AddAsync(Realm, new Dictionary<string, CatalogValueType>
        {
            ["A"] = CatalogValueType.Int, ["B"] = CatalogValueType.Int, ["C"] = CatalogValueType.Int, ["K"] = CatalogValueType.Keyword,
        }, Ct);
        Assert.Equal(["Int01", "Int02", "Int03", "Keyword01"], store.Rows.Select(r => r.Column).Order(StringComparer.Ordinal));
        var full = await Assert.ThrowsAsync<SearchAttributeRegistrationException>(async () =>
            await registry.AddAsync(Realm, new Dictionary<string, CatalogValueType> { ["D"] = CatalogValueType.Int }, Ct));
        Assert.Equal("Unable to create search attributes: cannot have more than 3 search attribute of type Int.", full.Message);

        // Temporal SQL: kayıtlı olmayan ad sessizce geçilir, önceden tanımlı ad reddedilir; sütun temizlendikten sonra
        // yeniden verilir.
        await registry.RemoveAsync(Realm, ["B", "Missing"], Ct);
        var reserved = await Assert.ThrowsAsync<SearchAttributeRegistrationException>(async () =>
            await registry.RemoveAsync(Realm, ["TemporalChangeVersion", "WorkflowId"], Ct));
        Assert.Equal("Unable to remove non-custom search attributes: [TemporalChangeVersion WorkflowId].", reserved.Message);
        await Assert.ThrowsAsync<SearchAttributeRegistrationException>(async () =>
            await registry.AddAsync(Realm, new Dictionary<string, CatalogValueType> { ["D"] = CatalogValueType.Int }, Ct));
        await store.ScrubSearchAttributeColumnAsync(Realm, "Int02", 10, TimeSpan.Zero, Ct);
        await registry.AddAsync(Realm, new Dictionary<string, CatalogValueType> { ["D"] = CatalogValueType.Int }, Ct);
        Assert.Equal("Int02", store.Rows.Single(r => r.Name == "D").Column);
        Assert.True((await registry.GetAsync(Realm, Ct)).Defines("D"));
    }

    [Fact]
    public async Task A_name_registered_with_another_type_is_refused_and_removed_columns_are_held_until_scrubbed()
    {
        var store = new FakeStore();
        var registry = new SearchAttributeRegistry(store, new FakeTimeProvider());
        await registry.AddAsync(Realm, new Dictionary<string, CatalogValueType> { ["Customer"] = CatalogValueType.Keyword }, Ct);
        await registry.AddAsync(Realm, new Dictionary<string, CatalogValueType> { ["Customer"] = CatalogValueType.Keyword }, Ct); // aynı tip: atlanır
        var mismatch = await Assert.ThrowsAsync<SearchAttributeRegistrationException>(async () =>
            await registry.AddAsync(Realm, new Dictionary<string, CatalogValueType> { ["Customer"] = CatalogValueType.Int }, Ct));
        Assert.Equal("Search attribute Customer is already registered with type Keyword; it cannot be registered as Int.", mismatch.Message);

        await registry.RemoveAsync(Realm, ["Customer"], Ct);
        await registry.AddAsync(Realm, new Dictionary<string, CatalogValueType> { ["Order"] = CatalogValueType.Keyword }, Ct);
        Assert.Equal("Keyword02", store.Rows.Single(r => r.Name == "Order").Column); // Keyword01 temizlenene kadar verilmez
        await store.ScrubSearchAttributeColumnAsync(Realm, "Keyword01", 10, TimeSpan.Zero, Ct);
        await registry.AddAsync(Realm, new Dictionary<string, CatalogValueType> { ["Region"] = CatalogValueType.Keyword }, Ct);
        Assert.Equal("Keyword01", store.Rows.Single(r => r.Name == "Region").Column);

        // Kaldırılıp aynı ad ve tiple yeniden eklenen attribute temizlenmekte olan sütununu (ve değerlerini) geri alır.
        await registry.RemoveAsync(Realm, ["Order"], Ct);
        await registry.AddAsync(Realm, new Dictionary<string, CatalogValueType> { ["Order"] = CatalogValueType.Keyword }, Ct);
        Assert.Equal("Keyword02", store.Rows.Single(r => r.Name == "Order").Column);
        Assert.Empty(store.Scrubs);
    }
}
