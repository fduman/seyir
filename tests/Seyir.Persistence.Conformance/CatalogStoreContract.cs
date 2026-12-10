using Seyir.Core;
using Seyir.Core.Ports;
using Seyir.Core.Visibility;

namespace Seyir.Persistence.Conformance;

/// <summary>
/// Görünürlük deposu sözleşmesi: sürüm korumalı upsert, Temporal SQL sırası (çalışanlar önde, kapanış ve başlangıç
/// azalan), imleçle sayfalama, realm ayrımı ve sayım.
/// </summary>
public abstract class CatalogStoreContract : IAsyncLifetime
{
    private static readonly RealmId Realm = new(Guid.Parse("12121212-3434-5656-7878-909090909090"));
    private static readonly DateTimeOffset T0 = new(2026, 11, 29, 8, 0, 0, TimeSpan.Zero);

    protected ICatalogStore Store { get; private set; } = null!;

    protected abstract Task<ICatalogStore> CreateStoreAsync();

    public async ValueTask InitializeAsync() => Store = await CreateStoreAsync();

    public virtual ValueTask DisposeAsync() => ValueTask.CompletedTask;

    private static CatalogEntry Entry(string id, Guid run, long version, DateTimeOffset start, DateTimeOffset? close = null, byte marker = 1,
        RealmId? realm = null) =>
        new(realm ?? Realm, id, run, version, "OrderFlow", "orders", close is null ? 1 : 2, start, start, close,
            close is null ? null : 10, close is null ? null : 2048, close is { } c ? (c - start).Ticks * 100 : null,
            null, null, id, run.ToString(), """{"Keyword01":"a","Int01":3}""", new Blob(new[] { marker }, new BlobFormat(BlobFormat.Protobuf, 1)));

    private static byte Marker(Blob blob) => blob.Data.Span[0];

    [Fact]
    public async Task Older_versions_do_not_overwrite_newer_ones()
    {
        var run = Guid.NewGuid();
        await Store.UpsertAsync(Entry("a", run, 5, T0, marker: 5), Ct);
        await Store.UpsertAsync(Entry("a", run, 4, T0, marker: 4), Ct); // geç işlenen eski görev
        Assert.Equal(5, Marker((await Store.ListAsync(new CatalogListRequest(Realm, 10, null), Ct)).Executions.Single()));

        await Store.UpsertAsync(Entry("a", run, 5, T0, marker: 6), Ct); // aynı sürüm yeniden yazılır (tekrar teslim)
        await Store.UpsertAsync(Entry("a", run, 7, T0, T0.AddMinutes(1), marker: 7), Ct);
        Assert.Equal(7, Marker((await Store.ListAsync(new CatalogListRequest(Realm, 10, null), Ct)).Executions.Single()));
        Assert.Equal(1, (await Store.CountAsync(new CatalogCountRequest(Realm), Ct)).Count);
    }

    [Fact]
    public async Task Batch_upsert_applies_the_version_rule_per_row()
    {
        var a = Guid.NewGuid();
        var b = Guid.NewGuid();
        await Store.UpsertManyAsync([], Ct); // boş liste: hiçbir şey
        // Aynı run aynı batch'te iki kez (eski sürüm sonra): satır başına sürüm kuralı.
        await Store.UpsertManyAsync([Entry("a", a, 5, T0, marker: 5), Entry("a", a, 4, T0, marker: 4), Entry("b", b, 1, T0, marker: 1)], Ct);
        var rows = (await Store.ListAsync(new CatalogListRequest(Realm, 10, null), Ct)).Executions.Select(Marker).Order().ToArray();
        Assert.Equal(new byte[] { 1, 5 }, rows);

        await Store.UpsertManyAsync([Entry("a", a, 5, T0, marker: 6), Entry("b", b, 0, T0, marker: 9)], Ct); // eşit sürüm yazılır, eski yazılmaz
        rows = (await Store.ListAsync(new CatalogListRequest(Realm, 10, null), Ct)).Executions.Select(Marker).Order().ToArray();
        Assert.Equal(new byte[] { 1, 6 }, rows);
    }

    [Fact]
    public async Task Batch_upsert_writes_more_rows_than_a_queue_page()
    {
        var entries = Enumerable.Range(0, 300).Select(i => Entry($"w{i}", Guid.NewGuid(), 1, T0.AddSeconds(i))).ToArray();
        await Store.UpsertManyAsync(entries, Ct);
        Assert.Equal(300, (await Store.CountAsync(new CatalogCountRequest(Realm), Ct)).Count);
    }

    [Fact]
    public async Task List_puts_running_first_then_newest_closed_and_pages_with_the_cursor()
    {
        // Çalışanlar (başlangıç azalan), sonra kapanmışlar (kapanış azalan). Aynı zamanlı iki kayıt run kimliğiyle ayrılır.
        await Store.UpsertAsync(Entry("closed-old", Guid.NewGuid(), 1, T0, T0.AddMinutes(1), marker: 5), Ct);
        await Store.UpsertAsync(Entry("running-old", Guid.NewGuid(), 1, T0.AddSeconds(1), marker: 2), Ct);
        await Store.UpsertAsync(Entry("closed-new", Guid.NewGuid(), 1, T0, T0.AddMinutes(2), marker: 3), Ct);
        await Store.UpsertAsync(Entry("running-new", Guid.NewGuid(), 1, T0.AddSeconds(2), marker: 1), Ct);
        await Store.UpsertAsync(Entry("same-time", Guid.NewGuid(), 1, T0, T0.AddMinutes(1), marker: 4), Ct);
        await Store.UpsertAsync(Entry("other-realm", Guid.NewGuid(), 1, T0.AddSeconds(3), realm: new RealmId(Guid.NewGuid())), Ct);

        var markers = new List<byte>();
        CatalogCursor? cursor = null;
        int pages = 0;
        do
        {
            var page = await Store.ListAsync(new CatalogListRequest(Realm, 2, cursor), Ct);
            Assert.InRange(page.Executions.Count, 1, 2);
            markers.AddRange(page.Executions.Select(Marker));
            cursor = page.Next;
            pages++;
        }
        while (cursor is not null);

        Assert.Equal(3, pages);
        Assert.Equal(new byte[] { 1, 2, 3 }, markers.Take(3));
        Assert.Equal(new byte[] { 4, 5 }, markers.Skip(3).Order()); // aynı kapanış: sırası run kimliğinden
        Assert.Equal(5, (await Store.CountAsync(new CatalogCountRequest(Realm), Ct)).Count);
    }

    [Fact]
    public async Task Exact_page_size_has_no_next_page()
    {
        await Store.UpsertAsync(Entry("only", Guid.NewGuid(), 1, T0), Ct);
        var page = await Store.ListAsync(new CatalogListRequest(Realm, 1, null), Ct);
        Assert.Single(page.Executions);
        Assert.Null(page.Next);
    }

    private static long Micros(DateTimeOffset t) => (t.UtcTicks - DateTimeOffset.UnixEpoch.UtcTicks) / 10;

    private static CatalogEntry Row(string id, Guid run, int status, string type, DateTimeOffset start, DateTimeOffset? close, string? attributes,
        byte marker) =>
        new(Realm, id, run, 1, type, "orders", status, start, start, close, close is null ? null : 10, null,
            close is { } c ? (c - start).Ticks * 100 : null, null, null, id, run.ToString(), attributes,
            new Blob(new[] { marker }, new BlobFormat(BlobFormat.Protobuf, 1)));

    [Fact]
    public async Task Visibility_queries_filter_with_temporal_semantics()
    {
        var b = Guid.NewGuid();
        await Store.UpsertAsync(Row("a", Guid.NewGuid(), 1, "OrderFlow", T0, null,
            $$"""{"Keyword01":"alpha-1","Int01":3,"Bool01":true,"Double01":1.5,"KeywordList01":["x","y"],"Text01":"hello brave world","Datetime01":{{Micros(T0)}}}""", 1), Ct);
        await Store.UpsertAsync(Row("b", b, 2, "OrderFlow", T0.AddSeconds(1), T0.AddMinutes(1),
            """{"Keyword01":"beta","Int01":7,"KeywordList01":["y"],"Text01":"goodbye"}""", 2), Ct);
        await Store.UpsertAsync(Row("c", Guid.NewGuid(), 3, "Other", T0.AddSeconds(2), T0.AddSeconds(3), null, 3), Ct);
        await Store.UpsertAsync(Row("other-realm", Guid.NewGuid(), 1, "OrderFlow", T0, null, null, 9) with { Realm = new RealmId(Guid.NewGuid()) }, Ct);

        async Task<byte[]> Matches(string query)
        {
            var filter = VisibilityQueries.Parse(query, null, T0.AddHours(1)).Filter;
            var page = await Store.ListAsync(new CatalogListRequest(Realm, 100, null, filter), Ct);
            return [.. page.Executions.Select(Marker).Order()];
        }

        Assert.Equal(new byte[] { 1 }, await Matches("ExecutionStatus = 'Running'"));
        Assert.Equal(new byte[] { 2, 3 }, await Matches("ExecutionStatus IN ('Completed', 'Failed')"));
        Assert.Equal(new byte[] { 1 }, await Matches("Keyword01 STARTS_WITH 'alp'"));
        Assert.Equal(new byte[] { 1, 2 }, await Matches("Keyword01 NOT STARTS_WITH 'ALP'")); // önek büyük/küçük harf duyarlı; boş sütun dışarıda
        Assert.Equal(new byte[] { 1 }, await Matches("Int01 >= 3 AND Int01 < 7"));
        Assert.Equal(new byte[] { 1, 2 }, await Matches("Int01 BETWEEN 3 AND 7"));
        Assert.Equal(new byte[] { 1, 2 }, await Matches("KeywordList01 = 'y'"));
        Assert.Equal(new byte[] { 2, 3 }, await Matches("KeywordList01 != 'x'"));
        Assert.Equal(new byte[] { 1 }, await Matches("KeywordList01 IN ('x', 'z')"));
        Assert.Equal(new byte[] { 1 }, await Matches("Text01 = 'brave nothing'"));
        Assert.Equal(new byte[] { 2, 3 }, await Matches("Text01 != 'hello'"));
        Assert.Equal(new byte[] { 2, 3 }, await Matches("NOT (Text01 = 'hello')")); // attribute'u olmayan satır da kapsanır
        Assert.Equal(new byte[] { 2, 3 }, await Matches("NOT (KeywordList01 = 'x')"));
        Assert.Equal(new byte[] { 3 }, await Matches("Keyword01 IS NULL"));
        Assert.Equal(new byte[] { 1 }, await Matches("Bool01 = true"));
        Assert.Equal(new byte[] { 1 }, await Matches("Double01 > 1"));
        Assert.Equal(new byte[] { 1 }, await Matches("CloseTime IS NULL"));
        Assert.Equal(new byte[] { 2, 3 }, await Matches("StartTime > '2026-11-29T08:00:00.5Z'"));
        Assert.Equal(new byte[] { 1 }, await Matches("Datetime01 = '2026-11-29T08:00:00Z'"));
        Assert.Equal(new byte[] { 1, 2, 3 }, await Matches("StartTime < NOW() - '30m'"));
        Assert.Equal(new byte[] { 1, 3 }, await Matches("WorkflowType = 'Other' OR WorkflowId = 'a'"));
        Assert.Equal(new byte[] { 3 }, await Matches("NOT (WorkflowType = 'OrderFlow')"));
        Assert.Equal(new byte[] { 2 }, await Matches($"RunId = '{b}'"));
        Assert.Empty(await Matches("RunId = 'not-a-run-id'"));
        Assert.Equal(new byte[] { 2 }, await Matches("ExecutionDuration > '30s'"));

        var grouped = VisibilityQueries.Parse("GROUP BY ExecutionStatus", null, T0);
        var count = await Store.CountAsync(new CatalogCountRequest(Realm, grouped.Filter, grouped.GroupBy), Ct);
        Assert.Equal(3, count.Count);
        Assert.Equal(new (object?, long)[] { (1L, 1L), (2L, 1L), (3L, 1L) }, count.Groups.Select(g => (g.Value, g.Count)));
        var filtered = VisibilityQueries.Parse("WorkflowType = 'OrderFlow'", null, T0);
        Assert.Equal(2, (await Store.CountAsync(new CatalogCountRequest(Realm, filtered.Filter), Ct)).Count);
    }

    [Fact]
    public async Task Negations_prefixes_and_divisions_agree_across_stores()
    {
        await Store.UpsertAsync(Row("order-1", Guid.NewGuid(), 1, "OrderFlow", T0, null,
            """{"KeywordList01":["x"],"Text01":"hello world","Keyword01":"50%_off\\"}""", 1), Ct);
        await Store.UpsertAsync(Row("order-2", Guid.NewGuid(), 1, "OrderFlow", T0.AddSeconds(1), null,
            """{"KeywordList01":["y"],"Text01":"goodbye","Keyword01":"50xyoff"}""", 2), Ct);
        await Store.UpsertAsync(Row("orders", Guid.NewGuid(), 1, "OrderFlow", T0.AddSeconds(2), null, null, 3), Ct);
        await Store.UpsertAsync(Row("ordeR-4", Guid.NewGuid(), 1, "OrderFlow", T0.AddSeconds(3), null, """{"Keyword01":"çay-ı"}""", 4), Ct);
        await Store.UpsertAsync(Row("order-5", Guid.NewGuid(), 1, "Scheduler", T0.AddSeconds(4), null,
            """{"TemporalNamespaceDivision":"TemporalScheduler"}""", 5), Ct);

        async Task<byte[]> Matches(string query)
        {
            var filter = VisibilityQueries.Parse(query, null, T0).Filter;
            var page = await Store.ListAsync(new CatalogListRequest(Realm, 100, null, filter), Ct);
            return [.. page.Executions.Select(Marker).Order()];
        }

        // Dıştan NOT, olumsuz operatörle aynı: attribute'u olmayan run'lar da kapsanır.
        Assert.Equal(new byte[] { 2, 3, 4 }, await Matches("NOT KeywordList01 = 'x'"));
        Assert.Equal(new byte[] { 2, 3, 4 }, await Matches("KeywordList01 != 'x'"));
        Assert.Equal(new byte[] { 2, 3, 4 }, await Matches("NOT Text01 = 'hello'"));
        Assert.Equal(new byte[] { 1, 3, 4 }, await Matches("NOT (KeywordList01 IN ('y'))"));

        // Önek: büyük/küçük harf duyarlı; % ve _ joker değil; Unicode.
        Assert.Equal(new byte[] { 1, 2 }, await Matches("WorkflowId STARTS_WITH 'order-'"));
        Assert.Equal(new byte[] { 1, 2, 3 }, await Matches("WorkflowId STARTS_WITH 'order'"));
        Assert.Equal(new byte[] { 1 }, await Matches("Keyword01 STARTS_WITH '50%_'"));
        Assert.Equal(new byte[] { 1 }, await Matches("Keyword01 STARTS_WITH '50%_off\\\\'"));
        Assert.Equal(new byte[] { 4 }, await Matches("Keyword01 STARTS_WITH 'ça'"));
        Assert.Equal(new byte[] { 1, 2, 3, 4 }, await Matches("WorkflowId STARTS_WITH ''"));

        // Bölümlenmiş run yalnızca bölüm sorulunca görünür (Temporal varsayılanı).
        Assert.Equal(new byte[] { 5 }, await Matches("TemporalNamespaceDivision = 'TemporalScheduler'"));
        Assert.Equal(new byte[] { 1, 2, 3, 4, 5 }, await Matches("TemporalNamespaceDivision IS NULL OR TemporalNamespaceDivision IS NOT NULL"));
        Assert.Equal(4, (await Store.CountAsync(new CatalogCountRequest(Realm, VisibilityQueries.Parse("", null, T0).Filter), Ct)).Count);
    }

    [Fact]
    public async Task Filtered_listing_pages_with_the_cursor()
    {
        for (byte i = 1; i <= 7; i++)
        {
            string type = i % 2 == 0 ? "Other" : "OrderFlow";
            await Store.UpsertAsync(Row($"w{i}", Guid.NewGuid(), 1, type, T0.AddSeconds(i), null, $$"""{"Int01":{{i}}}""", i), Ct);
        }
        var filter = VisibilityQueries.Parse("WorkflowType = 'OrderFlow' AND Int01 > 1", null, T0).Filter;
        var markers = new List<byte>();
        CatalogCursor? cursor = null;
        do
        {
            var page = await Store.ListAsync(new CatalogListRequest(Realm, 2, cursor, filter), Ct);
            markers.AddRange(page.Executions.Select(Marker));
            cursor = page.Next;
        }
        while (cursor is not null);
        Assert.Equal(new byte[] { 7, 5, 3 }, markers); // başlangıç azalan
    }

    [Fact]
    public async Task Search_attribute_aliases_are_registered_atomically_per_realm()
    {
        var other = new RealmId(Guid.NewGuid());
        Assert.Empty(await Store.ListSearchAttributesAsync(Realm, Ct));
        Assert.True(await Store.AddSearchAttributesAsync(Realm,
            [new SearchAttributeAlias("CustomerId", "Keyword01", CatalogValueType.Keyword), new SearchAttributeAlias("Amount", "Int01", CatalogValueType.Int)], Ct));
        Assert.True(await Store.AddSearchAttributesAsync(other, [new SearchAttributeAlias("CustomerId", "Keyword01", CatalogValueType.Keyword)], Ct));

        // Ad ya da sütun çakışırsa hiçbiri eklenmez.
        Assert.False(await Store.AddSearchAttributesAsync(Realm,
            [new SearchAttributeAlias("Region", "Keyword02", CatalogValueType.Keyword), new SearchAttributeAlias("Customer", "Keyword01", CatalogValueType.Keyword)], Ct));
        Assert.False(await Store.AddSearchAttributesAsync(Realm, [new SearchAttributeAlias("Amount", "Int02", CatalogValueType.Int)], Ct));
        Assert.Equal(
            [new SearchAttributeAlias("Amount", "Int01", CatalogValueType.Int), new SearchAttributeAlias("CustomerId", "Keyword01", CatalogValueType.Keyword)],
            await Store.ListSearchAttributesAsync(Realm, Ct));

        // Silinen adın sütunu yeniden verilebilir; öbür realm etkilenmez.
        await Store.RemoveSearchAttributesAsync(Realm, ["Amount", "Missing"], Ct);
        Assert.True(await Store.AddSearchAttributesAsync(Realm, [new SearchAttributeAlias("Quantity", "Int01", CatalogValueType.Int)], Ct));
        Assert.Equal(["CustomerId", "Quantity"], (await Store.ListSearchAttributesAsync(Realm, Ct)).Select(a => a.Name));
        Assert.Equal([new SearchAttributeAlias("CustomerId", "Keyword01", CatalogValueType.Keyword)], await Store.ListSearchAttributesAsync(other, Ct));
    }

    [Fact]
    public async Task Namespaces_are_inserted_once_and_updated_optimistically()
    {
        var created = T0;
        var orders = new NamespaceRecord(RealmNames.IdOf("orders"), "orders", Temporalio.Api.Enums.V1.NamespaceState.Registered, "d", "o@x",
            TimeSpan.FromDays(3), new Dictionary<string, string> { ["team"] = "pay", ["ç"] = "ğ" }, 1, created, created);
        Assert.True(await Store.InsertNamespaceAsync(orders, Ct));
        Assert.False(await Store.InsertNamespaceAsync(orders with { Id = new RealmId(Guid.NewGuid()) }, Ct)); // aynı ad
        Assert.False(await Store.InsertNamespaceAsync(orders with { Name = "other" }, Ct)); // aynı kimlik
        var billing = orders with { Id = new RealmId(Guid.NewGuid()), Name = "billing", Data = new Dictionary<string, string>() };
        Assert.True(await Store.InsertNamespaceAsync(billing, Ct));

        var listed = (await Store.ListNamespacesAsync(Ct)).OrderBy(r => r.Name, StringComparer.Ordinal).ToList();
        Assert.Equal(["billing", "orders"], listed.Select(r => r.Name));
        var read = listed[1];
        Assert.Equal((orders.Id, "d", "o@x", TimeSpan.FromDays(3), 1L, created), (read.Id, read.Description, read.OwnerEmail, read.Retention, read.Version, read.CreatedAt));
        Assert.Equal(orders.Data.OrderBy(d => d.Key, StringComparer.Ordinal), read.Data.OrderBy(d => d.Key, StringComparer.Ordinal));

        // Sürüm koruması ve ad çakışması.
        var deleted = read with
        {
            Name = "orders-deleted-x", FormerName = "orders", State = Temporalio.Api.Enums.V1.NamespaceState.Deleted, Version = 2,
            UpdatedAt = T0.AddMinutes(1), DeletedAt = T0.AddMinutes(1),
        };
        Assert.False(await Store.UpdateNamespaceAsync(deleted, expectedVersion: 5, Ct));
        Assert.False(await Store.UpdateNamespaceAsync(deleted with { Name = "billing" }, expectedVersion: 1, Ct));
        Assert.True(await Store.UpdateNamespaceAsync(deleted, expectedVersion: 1, Ct));
        var after = (await Store.ListNamespacesAsync(Ct)).Single(r => r.Id == orders.Id);
        Assert.Equal(("orders-deleted-x", "orders", Temporalio.Api.Enums.V1.NamespaceState.Deleted, 2L, T0.AddMinutes(1)),
            (after.Name, after.FormerName, after.State, after.Version, after.DeletedAt));
        // Ad boşaldı: yeni kayıt alabilir.
        Assert.True(await Store.InsertNamespaceAsync(orders with { Id = new RealmId(Guid.NewGuid()) }, Ct));
    }

    [Fact]
    public async Task Deleted_realms_are_purged_in_batches_with_progress_per_cell()
    {
        var other = new RealmId(Guid.NewGuid());
        for (int i = 0; i < 5; i++)
        {
            await Store.UpsertAsync(Entry($"w{i}", Guid.NewGuid(), 1, T0), Ct);
        }
        await Store.UpsertAsync(Entry("keep", Guid.NewGuid(), 1, T0, realm: other), Ct);
        Assert.True(await Store.AddSearchAttributesAsync(Realm, [new SearchAttributeAlias("CustomerId", "Keyword01", CatalogValueType.Keyword)], Ct));

        // Parça dolu: eşleme henüz silinmez; son parça (eksik) eşlemeyi de siler.
        Assert.Equal(3, await Store.DeleteRealmVisibilityAsync(Realm, 3, Ct));
        Assert.Single(await Store.ListSearchAttributesAsync(Realm, Ct));
        Assert.Equal(2, await Store.DeleteRealmVisibilityAsync(Realm, 3, Ct));
        Assert.Empty(await Store.ListSearchAttributesAsync(Realm, Ct));
        Assert.Equal(0, await Store.DeleteRealmVisibilityAsync(Realm, 3, Ct));
        Assert.Empty((await Store.ListAsync(new CatalogListRequest(Realm, 10, null), Ct)).Executions);
        Assert.Single((await Store.ListAsync(new CatalogListRequest(other, 10, null), Ct)).Executions);

        var ns = new NamespaceRecord(Realm, "purged", Temporalio.Api.Enums.V1.NamespaceState.Deleted, "", "", TimeSpan.FromDays(1),
            new Dictionary<string, string>(), 1, T0, T0, "former", T0);
        Assert.True(await Store.InsertNamespaceAsync(ns, Ct));
        Assert.True(await Store.InsertNamespaceAsync(ns with { Id = other, Name = "purged-other" }, Ct));
        Assert.Equal(0, await Store.CountPurgedCellsAsync(Realm, Ct));
        await Store.MarkCellPurgedAsync(Realm, new CellId(1), Ct);
        await Store.MarkCellPurgedAsync(Realm, new CellId(1), Ct); // tekrar zararsız
        await Store.MarkCellPurgedAsync(Realm, new CellId(2), Ct);
        await Store.MarkCellPurgedAsync(other, new CellId(1), Ct);
        Assert.Equal(2, await Store.CountPurgedCellsAsync(Realm, Ct));

        // Temizlenme zamanı namespace kaydında.
        Assert.True(await Store.UpdateNamespaceAsync(ns with { Version = 2, PurgedAt = T0.AddMinutes(2) }, 1, Ct));
        Assert.Equal(T0.AddMinutes(2), (await Store.ListNamespacesAsync(Ct)).Single(r => r.Id == Realm).PurgedAt);
        Assert.Equal(0, await Store.CountPurgedCellsAsync(Realm, Ct)); // ilerleme kayıtları temizlendi işaretiyle silinir
        Assert.Equal(1, await Store.CountPurgedCellsAsync(other, Ct));
        // Temizlendikten sonra geç kalan bir düğümün işareti yetim kayıt bırakmaz.
        await Store.MarkCellPurgedAsync(Realm, new CellId(3), Ct);
        Assert.Equal(0, await Store.CountPurgedCellsAsync(Realm, Ct));
    }

    [Fact]
    public async Task Text_index_follows_updates()
    {
        var run = Guid.NewGuid();
        await Store.UpsertAsync(Row("t", run, 1, "OrderFlow", T0, null, """{"Text01":"first words"}""", 1), Ct);
        await Store.UpsertAsync(Row("t", run, 1, "OrderFlow", T0, null, """{"Text01":"second words"}""", 1) with { Version = 2 }, Ct);
        var first = VisibilityQueries.Parse("Text01 = 'first'", null, T0).Filter;
        var second = VisibilityQueries.Parse("Text01 = 'second'", null, T0).Filter;
        Assert.Empty((await Store.ListAsync(new CatalogListRequest(Realm, 10, null, first), Ct)).Executions);
        Assert.Single((await Store.ListAsync(new CatalogListRequest(Realm, 10, null, second), Ct)).Executions);
    }

    [Fact]
    public async Task Removed_attribute_columns_are_scrubbed_in_batches_before_they_are_released()
    {
        Assert.True(await Store.AddSearchAttributesAsync(Realm, [new SearchAttributeAlias("Customer", "Keyword01", CatalogValueType.Keyword)], Ct));
        for (int i = 0; i < 3; i++)
        {
            await Store.UpsertAsync(Row($"s{i}", Guid.NewGuid(), 1, "OrderFlow", T0, null, """{"Keyword01":"c-42","Int01":7}""", 1), Ct);
        }
        await Store.RemoveSearchAttributesAsync(Realm, ["Customer"], Ct);
        var scrub = Assert.Single(await Store.ListSearchAttributeScrubsAsync(Ct));
        Assert.Equal((Realm, "Keyword01", "Customer", CatalogValueType.Keyword), (scrub.Realm, scrub.Column, scrub.Name, scrub.Type));
        Assert.Empty(await Store.ListSearchAttributesAsync(Realm, Ct));

        var stale = VisibilityQueries.Parse("Keyword01 = 'c-42'", null, T0).Filter;
        var other = VisibilityQueries.Parse("Int01 = 7", null, T0).Filter;
        Assert.Equal(2, await Store.ScrubSearchAttributeColumnAsync(Realm, "Keyword01", 2, TimeSpan.Zero, Ct));
        Assert.Single(await Store.ListSearchAttributeScrubsAsync(Ct)); // parti doluydu: işaret kalır
        Assert.Equal(1, await Store.ScrubSearchAttributeColumnAsync(Realm, "Keyword01", 2, TimeSpan.FromDays(1), Ct));
        Assert.Single(await Store.ListSearchAttributeScrubsAsync(Ct)); // henüz yerleşmedi
        Assert.Equal(0, await Store.ScrubSearchAttributeColumnAsync(Realm, "Keyword01", 2, TimeSpan.Zero, Ct));
        Assert.Empty(await Store.ListSearchAttributeScrubsAsync(Ct));
        Assert.Equal(0, await Store.ScrubSearchAttributeColumnAsync(Realm, "Keyword01", 2, TimeSpan.Zero, Ct)); // işaret yok

        // Yeniden ekleme işareti kaldırır: temizlik yeniden eklenen değerlere dokunmaz.
        Assert.True(await Store.AddSearchAttributesAsync(Realm, [new SearchAttributeAlias("Region", "Keyword02", CatalogValueType.Keyword)], Ct));
        await Store.RemoveSearchAttributesAsync(Realm, ["Region"], Ct);
        Assert.True(await Store.AddSearchAttributesAsync(Realm, [new SearchAttributeAlias("Region", "Keyword02", CatalogValueType.Keyword)], Ct));
        Assert.Empty(await Store.ListSearchAttributeScrubsAsync(Ct));
        Assert.Empty((await Store.ListAsync(new CatalogListRequest(Realm, 10, null, stale), Ct)).Executions);
        Assert.Equal(3, (await Store.ListAsync(new CatalogListRequest(Realm, 10, null, other), Ct)).Executions.Count); // diğer sütunlar durur
        await Assert.ThrowsAsync<ArgumentException>(async () => await Store.ScrubSearchAttributeColumnAsync(Realm, "run_id; --", 1, TimeSpan.Zero, Ct));
    }
}
