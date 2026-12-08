using Seyir.Core;
using Seyir.Core.Ports;
using Seyir.MemoryStore;

namespace Seyir.Persistence.Conformance;

public sealed class InMemoryIsolationTests
{
    [Fact]
    public async Task Lease_state_is_copied_on_write_and_read()
    {
        var stores = new InMemoryStoreSet();
        var bytes = new byte[] { 1, 2 };
        var cell = new CellId(1);
        var format = new BlobFormat(BlobFormat.Protobuf, 1);
        await stores.GetOrCreateAsync(cell, () => new Blob(bytes, format), Ct);
        bytes[0] = 9;

        var first = await stores.GetOrCreateAsync(cell, () => throw new InvalidOperationException(), Ct);
        Assert.Equal(new byte[] { 1, 2 }, first.State.Data.ToArray());
        var exposed = System.Runtime.InteropServices.MemoryMarshal.TryGetArray(first.State.Data, out var segment);
        Assert.True(exposed);
        segment.Array![segment.Offset] = 8;
        var second = await stores.GetOrCreateAsync(cell, () => throw new InvalidOperationException(), Ct);
        Assert.Equal(new byte[] { 1, 2 }, second.State.Data.ToArray());
    }

    [Fact]
    public async Task Concurrent_setting_proposals_have_one_winner_across_threads()
    {
        var store = new InMemoryClusterSettingsStore();
        var results = await Task.WhenAll(Enumerable.Range(0, 100).Select(i => Task.Run(async () =>
            await store.GetOrInitAsync("cell_count", i.ToString(System.Globalization.CultureInfo.InvariantCulture), Ct))));
        Assert.Single(results.Distinct());
    }
}