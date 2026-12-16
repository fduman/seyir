using Seyir.Core.Ports;

namespace Seyir.Persistence.Conformance;

/// <summary>Nexus endpoint deposu sözleşmesi: ad tekil, satır sürümüyle iyimser yazı, her değişiklikte artan tablo sürümü.</summary>
public abstract class NexusEndpointStoreContract : IAsyncLifetime
{
    private static readonly BlobFormat Pb = new(BlobFormat.Protobuf, 1);

    protected INexusEndpointStore Store { get; private set; } = null!;

    protected abstract Task<INexusEndpointStore> CreateStoreAsync();

    public async ValueTask InitializeAsync() => Store = await CreateStoreAsync();

    public virtual ValueTask DisposeAsync() => ValueTask.CompletedTask;

    private static Blob Body(byte value) => new(new byte[] { value, 0, 255 }, Pb);

    private static Guid Id(int n) => new($"00000000-0000-7000-8000-{n:D12}");

    [Fact]
    public async Task An_empty_table_has_version_zero()
    {
        Assert.Equal(0, await Store.GetVersionAsync(Ct));
        var table = await Store.ListAsync(Ct);
        Assert.Equal(0, table.Version);
        Assert.Empty(table.Rows);
    }

    [Fact]
    public async Task Endpoints_are_listed_by_id_with_their_bodies()
    {
        // Kimliğin bayt sırası: .NET'in karışık uçlu sırası farklı sonuç verirdi.
        var high = new Guid("02000000-0000-7000-8000-000000000000");
        var low = new Guid("00000001-0000-7000-8000-000000000000");
        Assert.Equal(new NexusEndpointWrite(NexusEndpointWriteOutcome.Saved, 1), await Store.CreateAsync(high, "b", Body(2), Ct));
        Assert.Equal(new NexusEndpointWrite(NexusEndpointWriteOutcome.Saved, 1), await Store.CreateAsync(low, "a", Body(1), Ct));

        var table = await Store.ListAsync(Ct);
        Assert.Equal(2, table.Version);
        Assert.Equal([(low, "a", 1L), (high, "b", 1L)], table.Rows.Select(r => (r.Id, r.Name, r.Version)));
        Assert.Equal(new byte[] { 1, 0, 255 }, table.Rows[0].Data.Data.ToArray());
        Assert.Equal(Pb, table.Rows[0].Data.Format);
    }

    [Fact]
    public async Task A_name_is_unique_and_a_rejected_write_changes_nothing()
    {
        await Store.CreateAsync(Id(1), "orders", Body(1), Ct);
        await Store.CreateAsync(Id(2), "billing", Body(2), Ct);
        Assert.Equal(NexusEndpointWriteOutcome.NameTaken, (await Store.CreateAsync(Id(3), "orders", Body(3), Ct)).Outcome);
        Assert.Equal(new NexusEndpointWrite(NexusEndpointWriteOutcome.NameTaken, 1), await Store.UpdateAsync(Id(2), 1, "orders", Body(3), Ct));
        Assert.Equal(NexusEndpointWriteOutcome.Saved, (await Store.CreateAsync(Id(4), "Orders", Body(4), Ct)).Outcome); // büyük-küçük harf ayrı

        var table = await Store.ListAsync(Ct);
        Assert.Equal(3, table.Version);
        Assert.Equal(["orders", "billing", "Orders"], table.Rows.Select(r => r.Name));
        Assert.Equal(2, table.Rows[1].Data.Data.Span[0]);
    }

    [Fact]
    public async Task An_update_needs_the_current_row_version()
    {
        await Store.CreateAsync(Id(1), "orders", Body(1), Ct);
        Assert.Equal(new NexusEndpointWrite(NexusEndpointWriteOutcome.Saved, 2), await Store.UpdateAsync(Id(1), 1, "orders", Body(2), Ct));
        Assert.Equal(new NexusEndpointWrite(NexusEndpointWriteOutcome.VersionMismatch, 2), await Store.UpdateAsync(Id(1), 1, "orders", Body(3), Ct));
        Assert.Equal(new NexusEndpointWrite(NexusEndpointWriteOutcome.Saved, 3), await Store.UpdateAsync(Id(1), 2, "renamed", Body(4), Ct));
        Assert.Equal(NexusEndpointWriteOutcome.NotFound, (await Store.UpdateAsync(Id(9), 1, "x", Body(1), Ct)).Outcome);

        var table = await Store.ListAsync(Ct);
        Assert.Equal(3, table.Version);
        var row = Assert.Single(table.Rows);
        Assert.Equal(("renamed", 3L, (byte)4), (row.Name, row.Version, row.Data.Data.Span[0]));
        Assert.Equal(NexusEndpointWriteOutcome.Saved, (await Store.CreateAsync(Id(2), "orders", Body(1), Ct)).Outcome); // eski ad boşta
    }

    [Fact]
    public async Task A_deleted_endpoint_frees_its_name()
    {
        await Store.CreateAsync(Id(1), "orders", Body(1), Ct);
        Assert.True(await Store.DeleteAsync(Id(1), Ct));
        Assert.False(await Store.DeleteAsync(Id(1), Ct));
        Assert.Equal(2, await Store.GetVersionAsync(Ct));
        Assert.Equal(NexusEndpointWriteOutcome.Saved, (await Store.CreateAsync(Id(2), "orders", Body(1), Ct)).Outcome);
    }

    [Fact]
    public async Task Concurrent_writes_are_serialized()
    {
        // İlk yazı da yarışır: Mongo'da sürüm belgesi o anda oluşur.
        var sameName = await Task.WhenAll(Enumerable.Range(1, 8).Select(i => Store.CreateAsync(Id(i), "orders", Body(1), Ct).AsTask()));
        Assert.Single(sameName, w => w.Outcome == NexusEndpointWriteOutcome.Saved);
        Assert.Equal(7, sameName.Count(w => w.Outcome == NexusEndpointWriteOutcome.NameTaken));

        var row = Assert.Single((await Store.ListAsync(Ct)).Rows);
        var updates = await Task.WhenAll(Enumerable.Range(1, 8).Select(i => Store.UpdateAsync(row.Id, 1, "orders", Body((byte)i), Ct).AsTask()));
        Assert.Single(updates, w => w.Outcome == NexusEndpointWriteOutcome.Saved);
        Assert.Equal(7, updates.Count(w => w == new NexusEndpointWrite(NexusEndpointWriteOutcome.VersionMismatch, 2)));

        await Task.WhenAll(Enumerable.Range(11, 8).Select(i => Store.CreateAsync(Id(i), $"e{i}", Body(1), Ct).AsTask()));
        var table = await Store.ListAsync(Ct);
        Assert.Equal((10, 9), (table.Version, table.Rows.Count));
    }
}
