using Microsoft.Extensions.Time.Testing;
using Seyir.Core.Ports;
using Seyir.Core.Realms;
using Temporalio.Api.Enums.V1;

namespace Seyir.Core.Tests.Realms;

/// <summary>Namespace kaydı: kimlik kuralı, zorunluluk, durum kuralları, önbellek.</summary>
public sealed class NamespaceRegistryTests
{
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    /// <summary>Yalnızca namespace tablosunu ve görünürlük varlık denetimini taklit eden depo.</summary>
    private sealed class FakeStore : ICatalogStore
    {
        public List<NamespaceRecord> Rows { get; } = [];
        public int Reads { get; private set; }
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

        public ValueTask UpsertAsync(CatalogEntry entry, CancellationToken ct) => throw new NotSupportedException();
        public ValueTask<CatalogPage> ListAsync(CatalogListRequest request, CancellationToken ct) => throw new NotSupportedException();
        public ValueTask MarkCellPurgedAsync(RealmId realm, CellId cell, CancellationToken ct) => throw new NotSupportedException();
        public ValueTask<int> CountPurgedCellsAsync(RealmId realm, CancellationToken ct) => throw new NotSupportedException();
        public ValueTask<int> DeleteRealmVisibilityAsync(RealmId realm, int limit, CancellationToken ct) => throw new NotSupportedException();
        public ValueTask DeleteExecutionAsync(RealmId realm, Guid runId, CancellationToken ct) => throw new NotSupportedException();
        public ValueTask<CatalogCount> CountAsync(CatalogCountRequest request, CancellationToken ct) => throw new NotSupportedException();
        public ValueTask<IReadOnlyList<SearchAttributeAlias>> ListSearchAttributesAsync(RealmId realm, CancellationToken ct) => throw new NotSupportedException();
        public ValueTask<bool> AddSearchAttributesAsync(RealmId realm, IReadOnlyList<SearchAttributeAlias> aliases, CancellationToken ct) => throw new NotSupportedException();
        public ValueTask RemoveSearchAttributesAsync(RealmId realm, IReadOnlyCollection<string> names, CancellationToken ct) => throw new NotSupportedException();
        public ValueTask<IReadOnlyList<SearchAttributeScrub>> ListSearchAttributeScrubsAsync(CancellationToken ct) => throw new NotSupportedException();
        public ValueTask<int> ScrubSearchAttributeColumnAsync(RealmId realm, string column, int limit, TimeSpan settle, CancellationToken ct) =>
            throw new NotSupportedException();
    }

    private static readonly IReadOnlyDictionary<string, string> NoData = new Dictionary<string, string>();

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
        store.Rows[i] = store.Rows[i] with { Name = "orders-deleted-abcde", FormerName = "orders", State = NamespaceState.Deleted, DeletedAt = store.Rows[i].UpdatedAt - NamespaceRegistry.DefaultDeleteGrace, Version = 2 };
        var again = await new NamespaceRegistry(store, new FakeTimeProvider()).RegisterAsync("orders", "", "", null, NoData, Ct);
        Assert.NotEqual(RealmNames.IdOf("orders"), again.Id);
        Assert.Equal(NamespaceRegistry.DefaultRetention, again.Retention);
    }

    [Fact]
    public async Task Registration_is_required_except_for_default_and_the_development_setting()
    {
        var store = new FakeStore();
        var registry = new NamespaceRegistry(store, new FakeTimeProvider());
        var missing = await Assert.ThrowsAsync<NamespaceNotFoundException>(async () => await registry.ResolveAsync("typo", startsWork: false, Ct));
        Assert.Equal("Namespace typo is not found.", missing.Message);
        Assert.DoesNotContain(store.Rows, r => r.Name == "typo");

        // "default" ilk kullanımda kendiliğinden kaydedilir (açılışta kaydedilemediyse).
        Assert.Equal(RealmNames.IdOf(RealmNames.Default), (await registry.ResolveAsync(RealmNames.Default, startsWork: true, Ct)).Id);
        Assert.Contains(store.Rows, r => r.Name == RealmNames.Default);

        // Geliştirme ayarı: örtük kayıt açık.
        var auto = new NamespaceRegistry(store, new FakeTimeProvider(), autoRegister: true);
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
        await Assert.ThrowsAsync<NamespaceNotFoundException>(async () => await registry.ResolveAsync("typo", startsWork: false, Ct));
        int reads = store.Reads;
        for (int i = 0; i < 5; i++)
        {
            await Assert.ThrowsAsync<NamespaceNotFoundException>(async () => await registry.ResolveAsync("typo", startsWork: false, Ct));
        }
        Assert.Equal(reads, store.Reads); // bilinmeyen ad tabloyu en çok MissRefreshInterval'da bir yeniden okur
        time.Advance(NamespaceRegistry.MissRefreshInterval);
        await Assert.ThrowsAsync<NamespaceNotFoundException>(async () => await registry.ResolveAsync("typo", startsWork: false, Ct));
        Assert.Equal(reads + 1, store.Reads);
        // Kayıt olunca hemen görülür.
        await registry.RegisterAsync("typo", "", "", null, NoData, Ct);
        Assert.Equal("typo", (await registry.ResolveAsync("typo", startsWork: false, Ct)).Name);
    }

    [Fact]
    public async Task Deleting_renames_tombstones_and_blocks_reregistration_until_the_grace_ends()
    {
        var store = new FakeStore();
        var time = new FakeTimeProvider();
        var registry = new NamespaceRegistry(store, time, deleteGrace: TimeSpan.FromSeconds(30));
        var orders = await registry.RegisterAsync("orders", "", "", null, NoData, Ct);
        string prefix = orders.Id.Value.ToString()[..5];

        var deleted = await registry.DeleteAsync("orders", null, Ct);
        Assert.Equal(($"orders-deleted-{prefix}", NamespaceState.Deleted, "orders", orders.Id),
            (deleted.Name, deleted.State, deleted.FormerName, deleted.Id));
        Assert.Equal([deleted.Name], (await registry.PendingDeletionsAsync(Ct)).Select(r => r.Name));
        // Tekrar (eski ad bulunmaz; yeni adla ya da kimlikle aynı kayıt döner).
        Assert.Equal(deleted.Name, (await registry.DeleteAsync(null, orders.Id, Ct)).Name);
        Assert.Equal(deleted.Name, (await registry.DeleteAsync(deleted.Name, null, Ct)).Name);
        Assert.Equal("namespace orders is not found",
            (await Assert.ThrowsAsync<NamespaceRequestException>(async () => await registry.DeleteAsync("orders", null, Ct))).Message);

        // Eski ad bulunmaz; yeni adı InvalidState (Temporal).
        await Assert.ThrowsAsync<NamespaceNotFoundException>(async () => await registry.ResolveAsync("orders", startsWork: false, Ct));
        var invalid = await Assert.ThrowsAsync<NamespaceInvalidStateException>(async () => await registry.ResolveAsync(deleted.Name, startsWork: false, Ct));
        Assert.Equal(NamespaceState.Deleted, invalid.State);

        // Bekleme süresi içinde aynı ad kaydedilemez; sonra yeni (rastgele) kimlikle.
        await Assert.ThrowsAsync<NamespaceRecentlyDeletedException>(async () => await registry.RegisterAsync("orders", "", "", null, NoData, Ct));
        Assert.False(registry.DeleteGraceElapsed(deleted));
        time.Advance(TimeSpan.FromSeconds(30));
        Assert.True(registry.DeleteGraceElapsed(deleted));
        var again = await registry.RegisterAsync("orders", "", "", null, NoData, Ct);
        Assert.NotEqual(orders.Id, again.Id);

        await registry.MarkPurgedAsync(orders.Id, Ct);
        Assert.Empty(await registry.PendingDeletionsAsync(Ct));
        Assert.NotNull(store.Rows.Single(r => r.Id == orders.Id).PurgedAt);
    }

    [Fact]
    public async Task Deletion_validates_its_request_honours_protection_and_lengthens_colliding_names()
    {
        var store = new FakeStore();
        var registry = new NamespaceRegistry(store, new FakeTimeProvider(), protectedNames: ["critical"]);
        await registry.RegisterAsync("critical", "", "", null, NoData, Ct);
        Assert.Equal("namespace critical is protected from deletion",
            (await Assert.ThrowsAsync<NamespaceProtectedException>(async () => await registry.DeleteAsync("critical", null, Ct))).Message);
        Assert.Equal("namespace or namespace ID is required",
            (await Assert.ThrowsAsync<NamespaceRequestException>(async () => await registry.DeleteAsync(null, null, Ct))).Message);
        Assert.Equal("only one of namespace or namespace ID must be set",
            (await Assert.ThrowsAsync<NamespaceRequestException>(async () => await registry.DeleteAsync("x", new RealmId(Guid.NewGuid()), Ct))).Message);

        var a = await registry.RegisterAsync("a", "", "", null, NoData, Ct);
        string id = a.Id.Value.ToString();
        await registry.RegisterAsync($"a-deleted-{id[..5]}", "", "", null, NoData, Ct); // aynı adı taşıyan başka namespace
        Assert.Equal($"a-deleted-{id[..6]}", (await registry.DeleteAsync("a", null, Ct)).Name);
    }

    [Fact]
    public async Task Default_and_temporal_system_are_protected_unless_configured_and_default_does_not_reopen_by_itself()
    {
        var store = new FakeStore();
        var time = new FakeTimeProvider();
        var guarded = new NamespaceRegistry(store, time);
        await guarded.EnsureDefaultAsync(Ct);
        await Assert.ThrowsAsync<NamespaceProtectedException>(async () => await guarded.DeleteAsync(RealmNames.Default, null, Ct));
        Assert.Equal("Namespace name 'temporal-system' is reserved.",
            (await Assert.ThrowsAsync<NamespaceRequestException>(async () => await guarded.RegisterAsync(RealmNames.System, "", "", null, NoData, Ct))).Message);

        // Koruma kapatılınca silinebilir; bekleme süresinden sonra da kendiliğinden yeniden açılmaz (işçiler sessizce yeni
        // bir namespace'e yazmasın), açılışta da kaydedilmez; kullanıcı yeniden kaydedebilir.
        var registry = new NamespaceRegistry(store, time, protectedNames: [], deleteGrace: TimeSpan.FromSeconds(10));
        var first = await registry.ResolveAsync(RealmNames.Default, startsWork: true, Ct);
        await registry.DeleteAsync(RealmNames.Default, null, Ct);
        await Assert.ThrowsAsync<NamespaceNotFoundException>(async () => await registry.ResolveAsync(RealmNames.Default, startsWork: true, Ct));
        time.Advance(TimeSpan.FromSeconds(10));
        await registry.EnsureDefaultAsync(Ct);
        await Assert.ThrowsAsync<NamespaceNotFoundException>(async () => await registry.ResolveAsync(RealmNames.Default, startsWork: true, Ct));
        var again = await registry.RegisterAsync(RealmNames.Default, "", "", null, NoData, Ct);
        Assert.NotEqual(first.Id, again.Id);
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
