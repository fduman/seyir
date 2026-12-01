using Microsoft.Extensions.Time.Testing;
using Seyir.Core.Ports;
using Seyir.Core.Realms;
using Temporalio.Api.Enums.V1;

namespace Seyir.Core.Tests.Realms;

/// <summary>Namespace kaydı: kimlik kuralı, zorunluluk, eski verinin yeniden bağlanması, durum kuralları, önbellek.</summary>
public sealed class NamespaceRegistryTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    /// <summary>Yalnızca namespace tablosunu ve görünürlük varlık denetimini taklit eden depo.</summary>
    private sealed class FakeStore : ICatalogStore
    {
        public List<NamespaceRecord> Rows { get; } = [];
        public HashSet<RealmId> WithExecutions { get; } = [];
        public int Reads { get; private set; }
        public int ExecutionChecks { get; private set; }
        public bool Fail { get; set; }

        public ValueTask<IReadOnlyList<NamespaceRecord>> ListNamespacesAsync(CancellationToken ct)
        {
            Reads++;
            return Fail
                ? ValueTask.FromException<IReadOnlyList<NamespaceRecord>>(new InvalidOperationException("db down"))
                : ValueTask.FromResult<IReadOnlyList<NamespaceRecord>>([.. Rows]);
        }

        public ValueTask<bool> InsertNamespaceAsync(NamespaceRecord record, CancellationToken ct)
        {
            if (Rows.Any(r => r.Id == record.Id || r.Name == record.Name))
            {
                return ValueTask.FromResult(false);
            }
            Rows.Add(record);
            return ValueTask.FromResult(true);
        }

        public ValueTask<bool> UpdateNamespaceAsync(NamespaceRecord record, long expectedVersion, CancellationToken ct)
        {
            int i = Rows.FindIndex(r => r.Id == record.Id);
            if (i < 0 || Rows[i].Version != expectedVersion || Rows.Any(r => r.Name == record.Name && r.Id != record.Id))
            {
                return ValueTask.FromResult(false);
            }
            Rows[i] = record;
            return ValueTask.FromResult(true);
        }

        public ValueTask<bool> HasExecutionsAsync(RealmId realm, CancellationToken ct)
        {
            ExecutionChecks++;
            return ValueTask.FromResult(WithExecutions.Contains(realm));
        }

        public ValueTask UpsertAsync(CatalogEntry entry, CancellationToken ct) => throw new NotSupportedException();
        public ValueTask<CatalogPage> ListAsync(CatalogListRequest request, CancellationToken ct) => throw new NotSupportedException();
        public ValueTask<CatalogCount> CountAsync(CatalogCountRequest request, CancellationToken ct) => throw new NotSupportedException();
        public ValueTask<bool> IsBackfilledAsync(CellId cell, CancellationToken ct) => throw new NotSupportedException();
        public ValueTask MarkBackfilledAsync(CellId cell, CancellationToken ct) => throw new NotSupportedException();
        public ValueTask<IReadOnlyList<SearchAttributeAlias>> ListSearchAttributesAsync(RealmId realm, CancellationToken ct) => throw new NotSupportedException();
        public ValueTask<bool> AddSearchAttributesAsync(RealmId realm, IReadOnlyList<SearchAttributeAlias> aliases, CancellationToken ct) => throw new NotSupportedException();
        public ValueTask RemoveSearchAttributesAsync(RealmId realm, IReadOnlyCollection<string> names, CancellationToken ct) => throw new NotSupportedException();
    }

    private static readonly Dictionary<string, string> NoData = [];

    [Fact]
    public async Task Ids_are_derived_from_the_name_unless_already_used()
    {
        var store = new FakeStore();
        var registry = new NamespaceRegistry(store, new FakeTimeProvider());
        var orders = await registry.RegisterAsync("orders", "siparişler", "ops@example.com", TimeSpan.FromDays(7), new Dictionary<string, string> { ["k"] = "v" }, Ct);
        Assert.Equal(RealmNames.IdOf("orders"), orders.Id);
        Assert.Equal((NamespaceState.Registered, TimeSpan.FromDays(7), "v"), (orders.State, orders.Retention, orders.Data["k"]));
        await Assert.ThrowsAsync<NamespaceAlreadyExistsException>(async () => await registry.RegisterAsync("orders", "", "", null, NoData, Ct));

        // Silinmiş namespace'in kimliği kullanılmış sayılır (satır kalır, ad boşalır): aynı ad yeni, rastgele kimlik alır.
        int i = store.Rows.FindIndex(r => r.Name == "orders");
        store.Rows[i] = store.Rows[i] with { Name = "orders-deleted-abcde", FormerName = "orders", State = NamespaceState.Deleted, Version = 2 };
        var again = await new NamespaceRegistry(store, new FakeTimeProvider()).RegisterAsync("orders", "", "", null, NoData, Ct);
        Assert.NotEqual(RealmNames.IdOf("orders"), again.Id);
        Assert.Equal(NamespaceRegistry.DefaultRetention, again.Retention);
    }

    [Fact]
    public async Task Registration_is_required_once_enforced_except_for_namespaces_with_existing_data()
    {
        var store = new FakeStore();
        bool enforced = false;
        var registry = new NamespaceRegistry(store, new FakeTimeProvider(), () => enforced);
        // Biçim gelmeden: her ad kabul edilir (Faz 3 düğümleri gibi); depo (tablo henüz olmayabilir) okunmaz, kayıt değişmez.
        Assert.Equal(RealmNames.IdOf("early"), (await registry.ResolveAsync("early", startsWork: true, Ct)).Id);
        await registry.EnsureDefaultAsync(Ct);
        Assert.Equal((0, 0), (store.Reads, store.Rows.Count));
        await Assert.ThrowsAsync<NamespaceUnavailableException>(async () => await registry.RegisterAsync("early", "", "", null, NoData, Ct));

        enforced = true;
        var missing = await Assert.ThrowsAsync<NamespaceNotFoundException>(async () => await registry.ResolveAsync("typo", startsWork: false, Ct));
        Assert.Equal("Namespace typo is not found.", missing.Message);

        // Kayıt zorunlu olmadan önce kullanılmış namespace (görünürlük kaydı var): addan türetilen kimlikle kaydedilir.
        store.WithExecutions.Add(RealmNames.IdOf("legacy"));
        Assert.Equal(RealmNames.IdOf("legacy"), (await registry.ResolveAsync("legacy", startsWork: false, Ct)).Id);
        Assert.Contains(store.Rows, r => r.Name == "legacy");
        // "default" her zaman kendiliğinden kaydedilir; zorunluluktan önceki bellek kayıtları depoya geçişte atılır.
        Assert.Equal(RealmNames.IdOf(RealmNames.Default), (await registry.ResolveAsync(RealmNames.Default, startsWork: true, Ct)).Id);
        Assert.Null(await registry.FindAsync("early", Ct));

        // Geliştirme ayarı: örtük kayıt açık.
        var auto = new NamespaceRegistry(store, new FakeTimeProvider(), () => true, autoRegister: true);
        Assert.Equal("anything", (await auto.ResolveAsync("anything", startsWork: true, Ct)).Name);
    }

    [Fact]
    public async Task Deprecated_namespaces_cannot_start_work_and_state_changes_follow_temporal()
    {
        var store = new FakeStore();
        var registry = new NamespaceRegistry(store, new FakeTimeProvider());
        await registry.RegisterAsync("old", "", "", null, NoData, Ct);
        var updated = await registry.UpdateAsync("old", r => r with { State = NamespaceState.Deprecated, Description = "eski" }, Ct);
        Assert.Equal((2L, "eski"), (updated.Version, updated.Description));

        var invalid = await Assert.ThrowsAsync<NamespaceInvalidStateException>(async () => await registry.ResolveAsync("old", startsWork: true, Ct));
        Assert.Equal("Namespace old is in invalid state: Deprecated. Allowed states: [Registered].", invalid.Message);
        Assert.Equal(NamespaceState.Deprecated, (await registry.ResolveAsync("old", startsWork: false, Ct)).State);

        NamespaceRegistry.ValidateStateChange(NamespaceState.Registered, NamespaceState.Deprecated);
        Assert.Throws<NamespaceRequestException>(() => NamespaceRegistry.ValidateStateChange(NamespaceState.Deprecated, NamespaceState.Registered));
        Assert.Throws<NamespaceRequestException>(() => NamespaceRegistry.ValidateStateChange(NamespaceState.Registered, NamespaceState.Deleted));
        Assert.Throws<NamespaceRequestException>(() => NamespaceRegistry.ValidateRetention(TimeSpan.FromMinutes(5)));
        await Assert.ThrowsAsync<NamespaceRequestException>(async () => await registry.RegisterAsync("", "", "", null, NoData, Ct));
    }

    [Fact]
    public async Task Other_nodes_registrations_are_seen_on_the_first_miss_and_updates_retry_on_conflict()
    {
        var store = new FakeStore();
        var time = new FakeTimeProvider();
        var a = new NamespaceRegistry(store, time);
        var b = new NamespaceRegistry(store, time);
        await b.EnsureDefaultAsync(Ct);
        int reads = store.Reads;
        await a.RegisterAsync("shared", "", "", null, NoData, Ct);
        // b'nin listesi taze ama adı bilmiyor: bir kez yeniden okur.
        time.Advance(NamespaceRegistry.MissRefreshInterval);
        Assert.NotNull(await b.FindAsync("shared", Ct));
        Assert.True(store.Reads > reads);

        // b eski sürümü görüyor; a güncelledi: b'nin güncellemesi çakışır, güncel kayıtla yeniden dener.
        await a.UpdateAsync("shared", r => r with { Description = "a" }, Ct);
        var merged = await b.UpdateAsync("shared", r => r with { OwnerEmail = "b@example.com" }, Ct);
        Assert.Equal(("a", "b@example.com", 3L), (merged.Description, merged.OwnerEmail, merged.Version));
    }

    [Fact]
    public async Task Expired_lists_are_served_while_refreshing_and_survive_short_store_outages()
    {
        var store = new FakeStore();
        var time = new FakeTimeProvider();
        var registry = new NamespaceRegistry(store, time);
        await registry.RegisterAsync("a", "", "", null, NoData, Ct);
        Assert.NotNull(await registry.FindAsync("a", Ct));

        // Süresi doldu, depo okunamıyor: eski liste beklemeden verilir; arka plandaki okuma başarısız olur.
        time.Advance(NamespaceRegistry.RefreshInterval);
        store.Fail = true;
        Assert.NotNull(await registry.FindAsync("a", Ct));
        await Task.Delay(50, Ct); // arka plandaki okuma bitsin
        int reads = store.Reads;
        // Az önce başarısız oldu: art arda denenmez (bilinmeyen ad için bile).
        Assert.Null(await registry.FindAsync("b", Ct));
        Assert.Equal(reads, store.Reads);

        // StaleLimit'ten sonra eski liste de yok: Unavailable.
        time.Advance(NamespaceRegistry.StaleLimit);
        await Assert.ThrowsAsync<NamespaceRegistryUnavailableException>(async () => await registry.FindAsync("a", Ct));
        store.Fail = false;
        time.Advance(NamespaceRegistry.MissRefreshInterval);
        Assert.NotNull(await registry.FindAsync("a", Ct));
    }

    [Fact]
    public async Task Unknown_names_do_not_hit_the_store_on_every_request()
    {
        var store = new FakeStore();
        var time = new FakeTimeProvider();
        var registry = new NamespaceRegistry(store, time);
        await registry.EnsureDefaultAsync(Ct);
        for (int i = 0; i < 5; i++)
        {
            await Assert.ThrowsAsync<NamespaceNotFoundException>(async () => await registry.ResolveAsync("typo", startsWork: false, Ct));
        }
        Assert.Equal(1, store.ExecutionChecks);
        // Kayıt olunca hemen görülür.
        await registry.RegisterAsync("typo", "", "", null, NoData, Ct);
        Assert.Equal("typo", (await registry.ResolveAsync("typo", startsWork: false, Ct)).Name);
    }

    [Fact]
    public async Task Without_a_store_every_name_resolves_and_registrations_live_in_memory()
    {
        var registry = new NamespaceRegistry(null);
        Assert.Equal(RealmNames.IdOf("x"), (await registry.ResolveAsync("x", startsWork: true, Ct)).Id);
        await registry.RegisterAsync("y", "d", "", null, NoData, Ct);
        Assert.Equal(["x", "y"], (await registry.ListAsync(Ct)).Select(r => r.Name));
    }
}
