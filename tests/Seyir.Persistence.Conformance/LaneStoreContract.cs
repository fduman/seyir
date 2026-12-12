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

    private static LaneTask T(long no, byte b = 1, short subqueue = LaneSubqueues.Default, long pass = 0) =>
        new(no, new Blob(new[] { b }, new BlobFormat(BlobFormat.Protobuf, 1)), subqueue, pass);

    private static LaneTaskId Id(long no, short subqueue = LaneSubqueues.Default, long pass = 0) => new(subqueue, pass, no);

    /// <summary>Orta seviyeyi baştan okur (bu sözleşmedeki işlerin çoğu orada).</summary>
    private ValueTask<IReadOnlyList<LaneTask>> ReadAsync(LaneKey lane, int limit) =>
        Store.ReadAsync(lane, LaneSubqueues.Default, LaneCursor.Start, limit, Ct);

    /// <summary>
    /// Şema 4'ten önceki biçimde (subqueue ve pass yokken) yazılmış işleri içeren, sonra en son şemaya taşınmış bir store.
    /// Adapter desteklemiyorsa null.
    /// </summary>
    protected virtual Task<ILaneStore?> CreateStoreWithLegacyTasksAsync(LaneKey lane, IReadOnlyList<LaneTask> tasks) =>
        Task.FromResult<ILaneStore?>(null);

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
        Assert.Empty(await ReadAsync(Lane, 10));
        Assert.Single(await ReadAsync(other, 10));
        Assert.Equal(0, await Store.DeleteRealmAsync(Realm, 2, Ct)); // tekrar zararsız
    }

    [Fact]
    public async Task Tasks_are_read_in_order_after_a_position()
    {
        var epoch = await Store.AcquireAsync(Lane, Ct);
        Assert.True(await Store.AppendAsync(Lane, epoch, [T(30), T(10), T(20)], Ct));

        var all = await ReadAsync(Lane, 10);
        Assert.Equal(new long[] { 10, 20, 30 }, all.Select(t => t.TaskNo));
        var after = await Store.ReadAsync(Lane, LaneSubqueues.Default, new LaneCursor(0, 10), 1, Ct);
        Assert.Equal(20, after.Single().TaskNo);
    }

    [Fact]
    public async Task Stale_owner_can_neither_append_nor_complete()
    {
        var old = await Store.AcquireAsync(Lane, Ct);
        Assert.True(await Store.AppendAsync(Lane, old, [T(1)], Ct));
        var current = await Store.AcquireAsync(Lane, Ct);

        Assert.False(await Store.AppendAsync(Lane, old, [T(2)], Ct));
        Assert.False(await Store.CompleteAsync(Lane, old, [Id(1)], Ct));
        Assert.Single(await ReadAsync(Lane, 10));

        Assert.True(await Store.CompleteAsync(Lane, current, [Id(1)], Ct));
        Assert.Empty(await ReadAsync(Lane, 10));
    }

    [Fact]
    public async Task Append_and_complete_are_idempotent()
    {
        var epoch = await Store.AcquireAsync(Lane, Ct);
        Assert.True(await Store.AppendAsync(Lane, epoch, [T(5)], Ct));
        Assert.True(await Store.AppendAsync(Lane, epoch, [T(5)], Ct)); // belirsiz sonuç sonrası tekrar
        Assert.Single(await ReadAsync(Lane, 10));

        Assert.True(await Store.CompleteAsync(Lane, epoch, [Id(5)], Ct));
        Assert.True(await Store.CompleteAsync(Lane, epoch, [Id(5)], Ct));
    }

    [Fact]
    public async Task Many_tasks_are_completed_in_one_call()
    {
        var epoch = await Store.AcquireAsync(Lane, Ct);
        Assert.True(await Store.AppendAsync(Lane, epoch, [T(1), T(2), T(3)], Ct));
        Assert.True(await Store.CompleteAsync(Lane, epoch, [Id(1), Id(3), Id(99)], Ct)); // olmayan iş zararsız
        Assert.Equal(2, (await ReadAsync(Lane, 10)).Single().TaskNo);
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
        Assert.True(await Store.CompleteAsync(Lane, epoch, [Id(2)], Ct));
        Assert.Equal(2, await Store.CountAsync(Lane, 100, Ct));
    }

    [Fact]
    public async Task Counts_by_subqueue_are_capped_and_count_only_the_lane()
    {
        var epoch = await Store.AcquireAsync(Lane, Ct);
        Assert.Empty(await Store.CountBySubqueueAsync(Lane, 100, Ct));
        Assert.True(await Store.AppendAsync(Lane, epoch, [T(1, subqueue: 1), T(2), T(3), T(4, subqueue: 5, pass: 7)], Ct));
        var other = Lane with { Kind = LaneKind.Step };
        Assert.True(await Store.AppendAsync(other, await Store.AcquireAsync(other, Ct), [T(1, subqueue: 2)], Ct));

        var counts = await Store.CountBySubqueueAsync(Lane, 100, Ct);
        Assert.Equal(new Dictionary<short, long> { [1] = 1, [LaneSubqueues.Default] = 2, [5] = 1 }, counts.OrderBy(c => c.Key).ToDictionary());
        Assert.Equal(2, (await Store.CountBySubqueueAsync(Lane, 2, Ct)).Values.Sum());
        Assert.True(await Store.CompleteAsync(Lane, epoch, [Id(1, subqueue: 1)], Ct));
        Assert.False((await Store.CountBySubqueueAsync(Lane, 100, Ct)).ContainsKey(1));
    }

    [Fact]
    public async Task Max_pass_is_per_subqueue()
    {
        var epoch = await Store.AcquireAsync(Lane, Ct);
        Assert.Equal(0, await Store.MaxPassAsync(Lane, 2, Ct));
        Assert.True(await Store.AppendAsync(Lane, epoch, [T(1, subqueue: 1, pass: 900), T(2, subqueue: 2, pass: 40), T(3, subqueue: 2, pass: 70),
            T(4, subqueue: 2, pass: 5), T(5, subqueue: 3, pass: 800)], Ct));
        var other = Lane with { Kind = LaneKind.Step };
        Assert.True(await Store.AppendAsync(other, await Store.AcquireAsync(other, Ct), [T(1, subqueue: 2, pass: 5000)], Ct));

        Assert.Equal(70, await Store.MaxPassAsync(Lane, 2, Ct));
        Assert.Equal(900, await Store.MaxPassAsync(Lane, 1, Ct));
        Assert.Equal(0, await Store.MaxPassAsync(Lane, 4, Ct));
        Assert.True(await Store.CompleteAsync(Lane, epoch, [Id(3, subqueue: 2, pass: 70)], Ct));
        Assert.Equal(40, await Store.MaxPassAsync(Lane, 2, Ct));
    }

    [Fact]
    public async Task Lanes_are_isolated_by_realm_name_and_kind()
    {
        var a = await Store.AcquireAsync(Lane, Ct);
        var other = Lane with { Name = "payments" };
        var b = await Store.AcquireAsync(other, Ct);
        await Store.AppendAsync(Lane, a, [T(1)], Ct);
        await Store.AppendAsync(other, b, [T(2)], Ct);

        Assert.Equal(1, (await ReadAsync(Lane, 10)).Single().TaskNo);
        Assert.Equal(2, (await ReadAsync(other, 10)).Single().TaskNo);
        Assert.Empty(await ReadAsync(Lane with { Kind = LaneKind.Step }, 10));
    }

    [Fact]
    public async Task Tasks_are_read_by_subqueue_then_pass_then_task_and_reads_continue_into_later_subqueues()
    {
        var epoch = await Store.AcquireAsync(Lane, Ct);
        Assert.True(await Store.AppendAsync(Lane, epoch,
            [T(1, subqueue: 5), T(2, subqueue: 1, pass: 300), T(3, subqueue: 1, pass: 100), T(4, subqueue: 1, pass: 100), T(5, subqueue: 1), T(6)], Ct));

        var all = await Store.ReadAsync(Lane, 1, LaneCursor.Start, 10, Ct);
        Assert.Equal(new long[] { 5, 3, 4, 2, 6, 1 }, all.Select(t => t.TaskNo));
        Assert.Equal(new short[] { 1, 1, 1, 1, 3, 5 }, all.Select(t => t.Subqueue));
        Assert.Equal(new long[] { 0, 100, 100, 300, 0, 0 }, all.Select(t => t.Pass));
        // Konum (subqueue, pass, task_no): aynı pass'te sonraki iş, sonra büyük pass, sonra sonraki seviyeler baştan.
        Assert.Equal(new long[] { 4, 2 }, (await Store.ReadAsync(Lane, 1, new LaneCursor(100, 3), 2, Ct)).Select(t => t.TaskNo));
        Assert.Equal(new long[] { 6, 1 }, (await Store.ReadAsync(Lane, 1, new LaneCursor(300, 2), 10, Ct)).Select(t => t.TaskNo));
        Assert.Equal(new long[] { 6, 1 }, (await Store.ReadAsync(Lane, 2, new LaneCursor(long.MaxValue, long.MaxValue), 10, Ct)).Select(t => t.TaskNo));
        Assert.Equal(1, (await Store.ReadAsync(Lane, 3, new LaneCursor(0, 6), 10, Ct)).Single().TaskNo);
        Assert.Empty(await Store.ReadAsync(Lane, 5, new LaneCursor(0, 1), 10, Ct));
        Assert.Equal(6, await Store.CountAsync(Lane, 100, Ct));
    }

    [Fact]
    public async Task Default_level_tasks_with_and_without_pass_are_read_in_order()
    {
        // Varsayılan seviyede pass 0'lı işler pass'li işlerden önce (MongoDB'de ikisi farklı _id biçiminde).
        var epoch = await Store.AcquireAsync(Lane, Ct);
        Assert.True(await Store.AppendAsync(Lane, epoch, [T(1, pass: 30), T(2), T(3, subqueue: 2, pass: 7), T(4, pass: 10), T(5), T(6, subqueue: 4)], Ct));

        Assert.Equal(new long[] { 3, 2, 5, 4, 1, 6 }, (await Store.ReadAsync(Lane, 1, LaneCursor.Start, 10, Ct)).Select(t => t.TaskNo));
        var level = await ReadAsync(Lane, 10);
        Assert.Equal(new long[] { 2, 5, 4, 1, 6 }, level.Select(t => t.TaskNo));
        Assert.Equal(new long[] { 0, 0, 10, 30, 0 }, level.Select(t => t.Pass));
        Assert.Equal(new long[] { 4, 1, 6 }, (await Store.ReadAsync(Lane, LaneSubqueues.Default, level[1].Cursor, 10, Ct)).Select(t => t.TaskNo));
        Assert.Equal(new long[] { 1, 6 }, (await Store.ReadAsync(Lane, LaneSubqueues.Default, level[2].Cursor, 10, Ct)).Select(t => t.TaskNo));
        Assert.Equal(30, await Store.MaxPassAsync(Lane, LaneSubqueues.Default, Ct));
        Assert.Equal(new Dictionary<short, long> { [2] = 1, [3] = 4, [4] = 1 }, await Store.CountBySubqueueAsync(Lane, 100, Ct));

        Assert.True(await Store.CompleteAsync(Lane, epoch, [Id(2), Id(1, pass: 30), Id(6, subqueue: 4)], Ct));
        Assert.Equal(new long[] { 5, 4 }, (await ReadAsync(Lane, 10)).Select(t => t.TaskNo));
        Assert.Equal(10, await Store.MaxPassAsync(Lane, LaneSubqueues.Default, Ct));
    }

    [Fact]
    public async Task A_task_written_below_the_cursor_is_found_by_reading_from_the_start()
    {
        var epoch = await Store.AcquireAsync(Lane, Ct);
        Assert.True(await Store.AppendAsync(Lane, epoch, [T(10, pass: 50)], Ct));
        var read = await ReadAsync(Lane, 10);
        Assert.Empty(await Store.ReadAsync(Lane, LaneSubqueues.Default, read[^1].Cursor, 10, Ct));

        Assert.True(await Store.AppendAsync(Lane, epoch, [T(11, pass: 20)], Ct)); // daha küçük pass, daha büyük numara
        Assert.Empty(await Store.ReadAsync(Lane, LaneSubqueues.Default, read[^1].Cursor, 10, Ct));
        Assert.Equal(new long[] { 11, 10 }, (await ReadAsync(Lane, 10)).Select(t => t.TaskNo));
    }

    [Fact]
    public async Task Complete_deletes_by_the_full_key()
    {
        var epoch = await Store.AcquireAsync(Lane, Ct);
        Assert.True(await Store.AppendAsync(Lane, epoch, [T(7, subqueue: 1), T(7), T(8, pass: 40)], Ct));

        Assert.True(await Store.CompleteAsync(Lane, epoch, [Id(7, subqueue: 2), Id(8)], Ct)); // anahtar tutmuyor
        Assert.Equal(3, await Store.CountAsync(Lane, 100, Ct));
        Assert.True(await Store.CompleteAsync(Lane, epoch, [Id(7), Id(8, pass: 40)], Ct));
        Assert.Empty(await ReadAsync(Lane, 10));
        Assert.Equal(7, (await Store.ReadAsync(Lane, 1, LaneCursor.Start, 10, Ct)).Single().TaskNo);
    }

    [Fact]
    public async Task Tasks_written_before_subqueues_are_read_from_the_default_level()
    {
        var store = await CreateStoreWithLegacyTasksAsync(Lane, [T(1, 1), T(2, 2)]);
        if (store is null)
        {
            return; // adapter'ın eski biçimi yok
        }
        Store = store;
        var epoch = await Store.AcquireAsync(Lane, Ct);
        Assert.True(await Store.AppendAsync(Lane, epoch, [T(5L << 32, 3), T((5L << 32) + 1, 4, subqueue: 1)], Ct));

        var level = await ReadAsync(Lane, 10);
        Assert.Equal(new long[] { 1, 2, 5L << 32 }, level.Select(t => t.TaskNo));
        Assert.All(level, t => Assert.Equal((LaneSubqueues.Default, 0L), (t.Subqueue, t.Pass)));
        Assert.Equal(new byte[] { 1, 2, 3 }, level.Select(t => t.Payload.Data.Span[0]));
        Assert.Equal(new long[] { 2, 5L << 32 }, (await Store.ReadAsync(Lane, LaneSubqueues.Default, level[0].Cursor, 10, Ct)).Select(t => t.TaskNo));
        Assert.Single(await Store.ReadAsync(Lane, LaneSubqueues.Default, LaneCursor.Start, 1, Ct));
        Assert.Equal(4, await Store.CountAsync(Lane, 100, Ct));

        Assert.True(await Store.CompleteAsync(Lane, epoch, [.. level.Select(t => t.Id)], Ct));
        Assert.Empty(await ReadAsync(Lane, 10));
        Assert.Equal(1, await Store.CountAsync(Lane, 100, Ct));
    }
}
