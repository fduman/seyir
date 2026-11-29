using Seyir.Core;
using Seyir.Core.Ports;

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
        Assert.Equal(1, await Store.CountAsync(Realm, Ct));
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
        Assert.Equal(5, await Store.CountAsync(Realm, Ct));
    }

    [Fact]
    public async Task Exact_page_size_has_no_next_page()
    {
        await Store.UpsertAsync(Entry("only", Guid.NewGuid(), 1, T0), Ct);
        var page = await Store.ListAsync(new CatalogListRequest(Realm, 1, null), Ct);
        Assert.Single(page.Executions);
        Assert.Null(page.Next);
    }

    [Fact]
    public async Task Backfill_marker_is_per_cell_and_idempotent()
    {
        Assert.False(await Store.IsBackfilledAsync(new CellId(3), Ct));
        await Store.MarkBackfilledAsync(new CellId(3), Ct);
        await Store.MarkBackfilledAsync(new CellId(3), Ct);
        Assert.True(await Store.IsBackfilledAsync(new CellId(3), Ct));
        Assert.False(await Store.IsBackfilledAsync(new CellId(4), Ct));
    }
}
