using Seyir.Core.Ports;
using Seyir.Core;

namespace Seyir.Persistence.Conformance;

/// <summary>
/// Her veritabanı adapter'ının geçmesi gereken sözleşme. Yeni bir adapter yalnızca
/// <see cref="CreateStoreAsync"/>'i uygular; testler aynıdır.
/// </summary>
public abstract class CellLeaseStoreContract : IAsyncLifetime
{
    private static readonly Guid OwnerA = Guid.Parse("aaaaaaaa-0000-0000-0000-000000000001");
    private static readonly Guid OwnerB = Guid.Parse("bbbbbbbb-0000-0000-0000-000000000002");
    private static readonly Blob Empty = new(ReadOnlyMemory<byte>.Empty, new BlobFormat(BlobFormat.Protobuf, 1));

    protected ICellLeaseStore Store { get; private set; } = null!;

    protected abstract Task<ICellLeaseStore> CreateStoreAsync();

    public async Task InitializeAsync() => Store = await CreateStoreAsync();

    public virtual Task DisposeAsync() => Task.CompletedTask;

    [Fact]
    public async Task New_cell_starts_at_epoch_zero()
    {
        var lease = await Store.GetOrCreateAsync(new CellId(1), () => Empty, default);
        Assert.Equal(new Epoch(0), lease.Epoch);
    }

    [Fact]
    public async Task Owner_can_advance_its_own_epoch()
    {
        var cell = new CellId(2);
        await Store.GetOrCreateAsync(cell, () => Empty, default);
        var result = await Store.UpdateAsync(cell, new Epoch(0), new Epoch(1), OwnerA, Empty, default);
        Assert.True(result.IsHeld);
        Assert.True((await Store.AssertLeaseAsync(cell, new Epoch(1), OwnerA, default)).IsHeld);
    }

    [Fact]
    public async Task Stale_epoch_write_is_rejected_with_lease_lost()
    {
        var cell = new CellId(3);
        await Store.GetOrCreateAsync(cell, () => Empty, default);
        await Store.UpdateAsync(cell, new Epoch(0), new Epoch(1), OwnerA, Empty, default);

        var stale = await Store.UpdateAsync(cell, new Epoch(0), new Epoch(1), OwnerA, Empty, default);
        Assert.Equal(LeaseOutcome.Lost, stale.Outcome);
        Assert.Equal(new Epoch(1), stale.Actual);
    }

    [Fact]
    public async Task Assert_with_old_epoch_fails_after_takeover()
    {
        var cell = new CellId(4);
        await Store.GetOrCreateAsync(cell, () => Empty, default);
        await Store.UpdateAsync(cell, new Epoch(0), new Epoch(1), OwnerA, Empty, default);
        await Store.UpdateAsync(cell, new Epoch(1), new Epoch(2), OwnerB, Empty, default);

        var result = await Store.AssertLeaseAsync(cell, new Epoch(1), OwnerA, default);
        Assert.Equal(LeaseOutcome.Lost, result.Outcome);
        Assert.Equal(new Epoch(2), result.Actual);
    }

    [Fact]
    public async Task Stale_write_does_not_change_state()
    {
        var cell = new CellId(6);
        await Store.GetOrCreateAsync(cell, () => Empty, default);
        await Store.UpdateAsync(cell, new Epoch(0), new Epoch(1), OwnerA, Empty, default);
        var junk = new Blob(new byte[] { 9, 9, 9 }, new BlobFormat(BlobFormat.Protobuf, 1));
        await Store.UpdateAsync(cell, new Epoch(0), new Epoch(5), OwnerB, junk, default);

        var read = await Store.GetOrCreateAsync(cell, () => Empty, default);
        Assert.Equal(new Epoch(1), read.Epoch);
        Assert.Empty(read.State.Data.ToArray());
    }

    [Fact]
    public async Task Assert_requires_matching_owner_not_just_epoch()
    {
        var cell = new CellId(7);
        await Store.GetOrCreateAsync(cell, () => Empty, default);
        await Store.UpdateAsync(cell, new Epoch(0), new Epoch(1), OwnerA, Empty, default);

        Assert.True((await Store.AssertLeaseAsync(cell, new Epoch(1), OwnerA, default)).IsHeld);
        Assert.False((await Store.AssertLeaseAsync(cell, new Epoch(1), OwnerB, default)).IsHeld);
    }

    [Fact]
    public async Task Missing_cell_reports_actual_minus_one()
    {
        var result = await Store.AssertLeaseAsync(new CellId(9_999), new Epoch(1), OwnerA, default);
        Assert.Equal(LeaseOutcome.Lost, result.Outcome);
        Assert.Equal(new Epoch(-1), result.Actual);
    }

    [Fact]
    public async Task Concurrent_get_or_create_returns_one_row()
    {
        var cell = new CellId(8);
        var leases = await Task.WhenAll(Enumerable.Range(0, 8).Select(_ => Store.GetOrCreateAsync(cell, () => Empty, default).AsTask()));
        Assert.All(leases, l => Assert.Equal(new Epoch(0), l.Epoch));
    }

    [Fact]
    public async Task Concurrent_updates_with_same_expected_epoch_have_exactly_one_winner()
    {
        var cell = new CellId(10);
        await Store.GetOrCreateAsync(cell, () => Empty, default);
        var results = await Task.WhenAll(Enumerable.Range(0, 8).Select(i =>
            Store.UpdateAsync(cell, new Epoch(0), new Epoch(1), Guid.NewGuid(), Empty, default).AsTask()));
        Assert.Single(results, r => r.IsHeld);
    }

    [Fact]
    public async Task State_round_trips_byte_for_byte()
    {
        var cell = new CellId(5);
        await Store.GetOrCreateAsync(cell, () => Empty, default);
        var state = new Blob(new byte[] { 1, 2, 3, 250 }, new BlobFormat(BlobFormat.Protobuf, 7));
        await Store.UpdateAsync(cell, new Epoch(0), new Epoch(1), OwnerA, state, default);

        var read = await Store.GetOrCreateAsync(cell, () => Empty, default);
        Assert.Equal(state.Data.ToArray(), read.State.Data.ToArray());
        Assert.Equal(state.Format, read.State.Format);
    }
}
