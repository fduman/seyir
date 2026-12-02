using Seyir.Core;
using Seyir.Core.Ports;

namespace Seyir.Persistence.Conformance;

/// <summary>Lane store sözleşmesi: epoch fence, sıralı okuma, idempotent ekleme ve silme.</summary>
public abstract class LaneStoreContract : IAsyncLifetime
{
    private static readonly RealmId Realm = new(Guid.Parse("99999999-8888-7777-6666-555555555555"));
    private static readonly LaneKey Lane = new(Realm, "orders", LaneKind.Turn);

    protected ILaneStore Store { get; private set; } = null!;

    protected abstract Task<ILaneStore> CreateStoreAsync();

    public async ValueTask InitializeAsync() => Store = await CreateStoreAsync();

    public virtual ValueTask DisposeAsync() => ValueTask.CompletedTask;

    private static LaneTask T(long no, byte b = 1) => new(no, new Blob(new[] { b }, new BlobFormat(BlobFormat.Protobuf, 1)));

    [Fact]
    public async Task Acquire_increments_the_epoch()
    {
        Assert.Equal(new Epoch(1), await Store.AcquireAsync(Lane, Ct));
        Assert.Equal(new Epoch(2), await Store.AcquireAsync(Lane, Ct));
        Assert.Equal(new Epoch(1), await Store.AcquireAsync(Lane with { Kind = LaneKind.Step }, Ct)); // tür ayrı lane
    }

    [Fact]
    public async Task Deleting_a_realm_removes_its_lanes_and_fences_their_owners()
    {
        var epoch = await Store.AcquireAsync(Lane, Ct);
        Assert.True(await Store.AppendAsync(Lane, epoch, [T(1)], Ct));
        var other = new LaneKey(new RealmId(Guid.NewGuid()), "orders", LaneKind.Turn);
        var otherEpoch = await Store.AcquireAsync(other, Ct);
        Assert.True(await Store.AppendAsync(other, otherEpoch, [T(1)], Ct));

        Assert.True(await Store.AppendAsync(Lane, epoch, [T(2), T(3)], Ct));
        // İşler partilerle silinir; lane kaydı ilk partide gider (eski sahip artık yazamaz).
        Assert.Equal(2, await Store.DeleteRealmAsync(Realm, 2, Ct));
        Assert.False(await Store.AppendAsync(Lane, epoch, [T(4)], Ct)); // eski sahip yazamaz
        Assert.Equal(1, await Store.DeleteRealmAsync(Realm, 2, Ct));
        Assert.Empty(await Store.ReadAsync(Lane, 0, 10, Ct));
        Assert.Single(await Store.ReadAsync(other, 0, 10, Ct));
        Assert.Equal(0, await Store.DeleteRealmAsync(Realm, 2, Ct)); // tekrar zararsız
    }

    [Fact]
    public async Task Tasks_are_read_in_order_after_a_position()
    {
        var epoch = await Store.AcquireAsync(Lane, Ct);
        Assert.True(await Store.AppendAsync(Lane, epoch, [T(30), T(10), T(20)], Ct));

        var all = await Store.ReadAsync(Lane, 0, 10, Ct);
        Assert.Equal(new long[] { 10, 20, 30 }, all.Select(t => t.TaskNo));
        var after = await Store.ReadAsync(Lane, 10, 1, Ct);
        Assert.Equal(20, after.Single().TaskNo);
    }

    [Fact]
    public async Task Stale_owner_can_neither_append_nor_complete()
    {
        var old = await Store.AcquireAsync(Lane, Ct);
        Assert.True(await Store.AppendAsync(Lane, old, [T(1)], Ct));
        var current = await Store.AcquireAsync(Lane, Ct);

        Assert.False(await Store.AppendAsync(Lane, old, [T(2)], Ct));
        Assert.False(await Store.CompleteAsync(Lane, old, [1], Ct));
        Assert.Single(await Store.ReadAsync(Lane, 0, 10, Ct));

        Assert.True(await Store.CompleteAsync(Lane, current, [1], Ct));
        Assert.Empty(await Store.ReadAsync(Lane, 0, 10, Ct));
    }

    [Fact]
    public async Task Append_and_complete_are_idempotent()
    {
        var epoch = await Store.AcquireAsync(Lane, Ct);
        Assert.True(await Store.AppendAsync(Lane, epoch, [T(5)], Ct));
        Assert.True(await Store.AppendAsync(Lane, epoch, [T(5)], Ct)); // belirsiz sonuç sonrası tekrar
        Assert.Single(await Store.ReadAsync(Lane, 0, 10, Ct));

        Assert.True(await Store.CompleteAsync(Lane, epoch, [5], Ct));
        Assert.True(await Store.CompleteAsync(Lane, epoch, [5], Ct));
    }

    [Fact]
    public async Task Many_tasks_are_completed_in_one_call()
    {
        var epoch = await Store.AcquireAsync(Lane, Ct);
        Assert.True(await Store.AppendAsync(Lane, epoch, [T(1), T(2), T(3)], Ct));
        Assert.True(await Store.CompleteAsync(Lane, epoch, [1, 3, 99], Ct)); // olmayan iş zararsız
        Assert.Equal(2, (await Store.ReadAsync(Lane, 0, 10, Ct)).Single().TaskNo);
        Assert.True(await Store.CompleteAsync(Lane, epoch, [], Ct));
    }

    [Fact]
    public async Task Count_is_capped_and_counts_only_the_lane()
    {
        var epoch = await Store.AcquireAsync(Lane, Ct);
        Assert.Equal(0, await Store.CountAsync(Lane, 100, Ct));
        Assert.True(await Store.AppendAsync(Lane, epoch, [T(1), T(2), T(3)], Ct));
        var other = Lane with { Kind = LaneKind.Step };
        var otherEpoch = await Store.AcquireAsync(other, Ct);
        Assert.True(await Store.AppendAsync(other, otherEpoch, [T(1)], Ct));

        Assert.Equal(3, await Store.CountAsync(Lane, 100, Ct));
        Assert.Equal(2, await Store.CountAsync(Lane, 2, Ct));
        Assert.Equal(1, await Store.CountAsync(other, 100, Ct));
        Assert.True(await Store.CompleteAsync(Lane, epoch, [2], Ct));
        Assert.Equal(2, await Store.CountAsync(Lane, 100, Ct));
    }

    [Fact]
    public async Task Lanes_are_isolated_by_realm_name_and_kind()
    {
        var a = await Store.AcquireAsync(Lane, Ct);
        var other = Lane with { Name = "payments" };
        var b = await Store.AcquireAsync(other, Ct);
        await Store.AppendAsync(Lane, a, [T(1)], Ct);
        await Store.AppendAsync(other, b, [T(2)], Ct);

        Assert.Equal(1, (await Store.ReadAsync(Lane, 0, 10, Ct)).Single().TaskNo);
        Assert.Equal(2, (await Store.ReadAsync(other, 0, 10, Ct)).Single().TaskNo);
        Assert.Empty(await Store.ReadAsync(Lane with { Kind = LaneKind.Step }, 0, 10, Ct));
    }
}
