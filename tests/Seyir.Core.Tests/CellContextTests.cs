using Microsoft.Extensions.Time.Testing;
using Seyir.Core.Cells;
using Seyir.Core.Ports;
using Seyir.Core.Queues;
using Seyir.Testing;

namespace Seyir.Core.Tests;

/// <summary>Doğruluk kuralları 1 ve 3'ün testleri. Bellek içi store ve hata enjeksiyonuyla, deterministik.</summary>
public sealed class CellContextTests
{
    private static readonly Blob Empty = new(ReadOnlyMemory<byte>.Empty, new BlobFormat(BlobFormat.Protobuf, 1));
    private static readonly CellId Cell = new(7);

    /// <summary>Bir testin takılması yerine anlaşılır biçimde başarısız olması için üst sınır.</summary>
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);

    /// <summary>2^2 = 4 ID'lik blok: blok tükenmesi ve drain yolları birkaç yazıda tetiklenir.</summary>
    private static readonly CellContextOptions TinyBlocks = new() { TaskIdBlockBits = 2, DrainTimeout = TimeSpan.FromSeconds(5) };

    private static async Task<CellContext> AcquireAsync(ICellLeaseStore store, CellContextOptions? options = null) =>
        (await CellContext.AcquireAsync(Cell, store, () => Empty, options, Ct))!;

    [Fact]
    public async Task Reader_cannot_pass_an_uncommitted_write()
    {
        await using var ctx = await AcquireAsync(new InMemoryCellLeaseStore());

        var slow = (await ctx.BeginWriteAsync(1, Ct))!.Value;   // küçük ID, henüz commit edilmedi
        var fast = (await ctx.BeginWriteAsync(1, Ct))!.Value;   // büyük ID
        await ctx.CompleteWriteAsync(fast, outcomeKnown: true);

        Assert.Equal(slow.MinKey, ctx.DispatchReadLimit);

        await ctx.CompleteWriteAsync(slow, outcomeKnown: true);
        Assert.True(ctx.DispatchReadLimit > fast.MinKey);
    }

    [Fact]
    public async Task Earliest_noted_alarm_is_taken_once()
    {
        await using var ctx = await AcquireAsync(new InMemoryCellLeaseStore());
        Assert.Equal(CellContext.NoAlarm, ctx.TakeEarliestAlarm());

        static QueuedTask Task(CellQueueKind kind, long fireAt, long id) => new(kind, new QueueKey(fireAt, id), Empty);
        ctx.NoteQueued([Task(CellQueueKind.Alarm, 300, 1), Task(CellQueueKind.Dispatch, 0, 2)]);
        ctx.NoteQueued([Task(CellQueueKind.Alarm, 100, 3), Task(CellQueueKind.Alarm, 200, 4)]);
        Assert.Equal(100, ctx.TakeEarliestAlarm());
        Assert.Equal(CellContext.NoAlarm, ctx.TakeEarliestAlarm());

        ctx.NoteQueued([Task(CellQueueKind.Alarm, 500, 5)]); // sıfırlandı: eskisinden geç olan da görülür
        Assert.Equal(500, ctx.TakeEarliestAlarm());
    }

    [Fact]
    public async Task Ownership_assertion_detects_a_silent_takeover_and_releases_the_cell()
    {
        var store = new InMemoryCellLeaseStore();
        await using var old = await AcquireAsync(store);
        Assert.True(await old.AssertOwnedAsync(Ct));
        // Başka bir düğüm devraldı; eski sahip henüz yazmadığı için farkında değil.
        await using var taker = await AcquireAsync(store);
        Assert.True(old.IsOwned);
        Assert.False(await old.AssertOwnedAsync(Ct));
        Assert.False(old.IsOwned);
        Assert.True(old.Released.IsCompleted);
        Assert.True(await taker.AssertOwnedAsync(Ct));
    }

    [Fact]
    public async Task Closing_a_realm_waits_for_writes_bumps_the_epoch_and_is_inherited_by_the_next_owner()
    {
        var store = new InMemoryCellLeaseStore();
        var realm = new RealmId(Guid.NewGuid());
        var ctx = await AcquireAsync(store, TinyBlocks);
        var inFlight = (await ctx.BeginWriteAsync(1, Ct))!.Value;
        var epoch = ctx.Epoch;

        // Kapatma uçuştaki yazıyı bekler (yenileme gibi).
        var closing = ctx.CloseRealmAsync(realm, Ct).AsTask();
        await Task.Delay(50, Ct);
        Assert.False(closing.IsCompleted);
        Assert.False(ctx.IsRealmClosed(realm));
        await ctx.CompleteWriteAsync(inFlight, outcomeKnown: true);
        Assert.True(await closing.WaitAsync(Timeout, Ct));
        Assert.True(ctx.IsRealmClosed(realm));
        Assert.True(ctx.Epoch > epoch); // kapanıştan önceki epoch'la yapılan yazılar reddedilir
        Assert.False(ctx.IsRealmClosed(new RealmId(Guid.NewGuid())));
        Assert.True(await ctx.CloseRealmAsync(realm, Ct)); // tekrar: değişiklik yok

        // Sonraki sahip kapanışı kira durumundan devralır.
        await ctx.DisposeAsync();
        await using var next = await AcquireAsync(store);
        Assert.True(next.IsRealmClosed(realm));
    }

    [Fact]
    public async Task Unknown_outcome_bumps_epoch_before_releasing_reader()
    {
        await using var ctx = await AcquireAsync(new InMemoryCellLeaseStore());
        var epochBefore = ctx.Epoch;

        var ticket = (await ctx.BeginWriteAsync(1, Ct))!.Value;
        await ctx.CompleteWriteAsync(ticket, outcomeKnown: false);

        Assert.True(ctx.Epoch > epochBefore);
        Assert.True(ctx.IsFencedByOwnRenewal(ticket)); // geciken yazı artık fence'e takılır
    }

    [Fact]
    public async Task Renewal_never_steals_back_from_a_new_owner()
    {
        var store = new InMemoryCellLeaseStore();
        await using var first = await AcquireAsync(store);
        await using var second = await AcquireAsync(store);

        var ticket = (await first.BeginWriteAsync(1, Ct))!.Value;
        await first.CompleteWriteAsync(ticket, outcomeKnown: false); // yenileme dener, kaybettiğini anlar

        Assert.False(first.IsOwned);
        Assert.Equal(second.Epoch, store.Row(Cell).Epoch);
        Assert.Equal(second.Owner, store.Row(Cell).Owner);
    }

    [Theory]
    [InlineData(Fault.LostBeforeCommit)]
    [InlineData(Fault.LostAfterCommit)]
    public async Task Ambiguous_lease_write_is_resolved_not_reported_as_lost(Fault fault)
    {
        var store = new FaultInjectingCellLeaseStore(new InMemoryCellLeaseStore());
        await using var ctx = await AcquireAsync(store);
        var epochBefore = ctx.Epoch;

        store.InjectNext(fault);
        var ticket = (await ctx.BeginWriteAsync(1, Ct))!.Value;
        await ctx.CompleteWriteAsync(ticket, outcomeKnown: false);

        Assert.True(ctx.IsOwned);
        Assert.Equal(epochBefore.Next(), ctx.Epoch);
    }

    [Fact]
    public async Task Takeover_during_ambiguous_renewal_is_not_mistaken_for_our_write()
    {
        // Fable K1: A'nın yazısı işlemeden zaman aşımına uğrar; bu arada B aynı epoch'a geçer.
        // A yalnızca epoch'a baksaydı yazının işlediğini sanır, iki sahip aynı epoch'la çalışırdı.
        var inner = new InMemoryCellLeaseStore();
        var store = new FaultInjectingCellLeaseStore(inner);
        await using var ctx = await AcquireAsync(store);
        var next = ctx.Epoch.Next();
        var intruder = Guid.NewGuid();

        store.InjectNext(Fault.LostBeforeCommit);
        store.BeforeProbe = () => inner.ForceTakeover(Cell, next, intruder);
        var ticket = (await ctx.BeginWriteAsync(1, Ct))!.Value;
        await ctx.CompleteWriteAsync(ticket, outcomeKnown: false);

        Assert.False(ctx.IsOwned);
        Assert.Equal(intruder, inner.Row(Cell).Owner);
    }

    [Fact]
    public async Task Exhausted_lease_retries_release_the_cell()
    {
        var store = new FaultInjectingCellLeaseStore(new InMemoryCellLeaseStore());
        await using var ctx = await AcquireAsync(store);

        store.InjectNext(Fault.LostBeforeCommit, Fault.LostBeforeCommit, Fault.LostBeforeCommit);
        var ticket = (await ctx.BeginWriteAsync(1, Ct))!.Value;
        await ctx.CompleteWriteAsync(ticket, outcomeKnown: false);

        Assert.False(ctx.IsOwned);
        Assert.Null(await ctx.BeginWriteAsync(1, Ct));
    }

    [Fact]
    public async Task Block_exhaustion_waits_for_in_flight_writes_before_renewing()
    {
        await using var ctx = await AcquireAsync(new InMemoryCellLeaseStore(), TinyBlocks);
        var epoch = ctx.Epoch;

        var inFlight = (await ctx.BeginWriteAsync(3, Ct))!.Value; // bloğun 3/4'ü
        var renewing = ctx.BeginWriteAsync(2, Ct).AsTask();       // sığmaz: yenileme, uçuştaki yazıyı bekler

        await Task.Delay(50, Ct);
        Assert.False(renewing.IsCompleted);
        Assert.Equal(epoch, ctx.Epoch);                                 // uçuştaki yazı varken epoch artmadı

        await ctx.CompleteWriteAsync(inFlight, outcomeKnown: true);
        var next = (await renewing)!.Value;
        Assert.Equal(epoch.Next(), next.Epoch);
        Assert.False(ctx.IsFencedByOwnRenewal(next));
    }

    [Fact]
    public async Task No_new_write_starts_while_renewal_drains()
    {
        // Fable Y1: yenileme drain ederken araya giren küçük bir yazı eski bloktan ID alıp sonra fence'lenmemeli.
        await using var ctx = await AcquireAsync(new InMemoryCellLeaseStore(), TinyBlocks);
        var inFlight = (await ctx.BeginWriteAsync(3, Ct))!.Value;
        var renewing = ctx.BeginWriteAsync(2, Ct).AsTask();
        await Task.Delay(50, Ct);

        var small = ctx.BeginWriteAsync(1, Ct).AsTask();          // eski blokta 1 ID kaldı ama beklemeli
        await Task.Delay(50, Ct);
        Assert.False(small.IsCompleted);

        await ctx.CompleteWriteAsync(inFlight, outcomeKnown: true);
        var a = (await renewing)!.Value;
        var b = (await small)!.Value;
        Assert.Equal(ctx.Epoch, a.Epoch);
        Assert.Equal(ctx.Epoch, b.Epoch);
    }

    [Fact]
    public async Task Ambiguous_write_does_not_wait_for_itself_and_healthy_writes_are_drained()
    {
        // Fable Y2: belirsiz yazının yenilemesi diğer sağlıklı yazıları beklemeli, onları "kira kaybı"na düşürmemeli.
        await using var ctx = await AcquireAsync(new InMemoryCellLeaseStore(), TinyBlocks);
        var healthy = (await ctx.BeginWriteAsync(1, Ct))!.Value;
        var ambiguous = (await ctx.BeginWriteAsync(1, Ct))!.Value;

        var fencing = ctx.CompleteWriteAsync(ambiguous, outcomeKnown: false).AsTask();
        await Task.Delay(50, Ct);
        Assert.False(fencing.IsCompleted);                              // sağlıklı yazıyı bekliyor
        Assert.Equal(healthy.Epoch, ctx.Epoch);

        await ctx.CompleteWriteAsync(healthy, outcomeKnown: true);
        await fencing;
        Assert.True(ctx.IsFencedByOwnRenewal(ambiguous));
        Assert.True(ctx.DispatchReadLimit > ambiguous.MinKey);         // belirsiz yazı fence'lendi, sınır ilerledi
    }

    [Fact]
    public async Task Cancelled_begin_does_not_leak_a_pending_write()
    {
        await using var ctx = await AcquireAsync(new InMemoryCellLeaseStore(), TinyBlocks);
        var inFlight = (await ctx.BeginWriteAsync(3, Ct))!.Value;

        using var cts = new CancellationTokenSource();
        var cancelled = ctx.BeginWriteAsync(2, cts.Token).AsTask();
        await Task.Delay(50, Ct);
        await cts.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => cancelled);

        await ctx.CompleteWriteAsync(inFlight, outcomeKnown: true);
        Assert.True(ctx.IsOwned);
        Assert.NotNull(await ctx.BeginWriteAsync(1, Ct));         // cell kilitlenmedi
    }

    [Fact]
    public async Task Read_limit_freezes_after_the_cell_is_released()
    {
        var store = new InMemoryCellLeaseStore();
        await using var ctx = await AcquireAsync(store);
        var pending = (await ctx.BeginWriteAsync(1, Ct))!.Value;
        var limit = ctx.DispatchReadLimit;

        store.ForceTakeover(Cell, ctx.Epoch.Next(), Guid.NewGuid());
        await ctx.CompleteWriteAsync(pending, outcomeKnown: false);    // yenileme başarısız, cell bırakılır

        Assert.False(ctx.IsOwned);
        Assert.Equal(limit, ctx.DispatchReadLimit);
    }

    [Fact]
    public async Task Ambiguous_completion_wakes_a_renewal_that_is_draining_it()
    {
        // Fable N1: yenileme W'yi drain ederken W belirsiz tamamlanır. Yenileme uyanmazsa cell DrainTimeout
        // boyunca kilitlenir ve sonra gereksiz yere bırakılırdı.
        var options = TinyBlocks with { DrainTimeout = TimeSpan.FromSeconds(30) };
        await using var ctx = await AcquireAsync(new InMemoryCellLeaseStore(), options);
        var w = (await ctx.BeginWriteAsync(3, Ct))!.Value;
        var renewing = ctx.BeginWriteAsync(2, Ct).AsTask();       // W'yi drain ediyor
        await Task.Delay(50, Ct);

        var fencing = ctx.CompleteWriteAsync(w, outcomeKnown: false).AsTask();
        try
        {
            await Task.WhenAll(renewing, fencing).WaitAsync(TimeSpan.FromSeconds(5), Ct);
        }
        catch (TimeoutException)
        {
            // aşağıdaki doğrulama ne olduğunu raporlar
        }

        Assert.True(renewing.IsCompletedSuccessfully && fencing.IsCompletedSuccessfully, "renewal did not wake up");
        Assert.True(ctx.IsOwned);
        Assert.True(ctx.IsFencedByOwnRenewal(w));
    }

    [Fact]
    public async Task Caller_cancellation_does_not_leak_into_the_lease_write()
    {
        // Fable N2: kira yazısı gönderildikten sonra çağıran iptal ederse bellekteki epoch geride kalmamalı.
        var inner = new InMemoryCellLeaseStore();
        var store = new BlockingLeaseStore(inner);
        await using var ctx = await AcquireAsync(store, TinyBlocks).WaitAsync(Timeout, Ct);
        var full = (await ctx.BeginWriteAsync(4, Ct).AsTask().WaitAsync(Timeout, Ct))!.Value;      // bloğu doldur
        await ctx.CompleteWriteAsync(full, outcomeKnown: true).AsTask().WaitAsync(Timeout, Ct);

        using var cts = new CancellationTokenSource();
        store.BlockNextUpdate();
        var renewing = ctx.BeginWriteAsync(1, cts.Token).AsTask();     // blok bitti: yenileme kira yazısında bekler
        await store.UpdateStarted.WaitAsync(Timeout, Ct);
        await cts.CancelAsync();
        store.Release();

        var ticket = await renewing.WaitAsync(Timeout, Ct);            // yazı iptalden etkilenmedi
        Assert.NotNull(ticket);
        Assert.True(ctx.IsOwned);
        Assert.Equal(inner.Row(Cell).Epoch, ctx.Epoch);
    }

    [Fact]
    public async Task Drain_timeout_releases_the_cell()
    {
        var time = new FakeTimeProvider();
        var options = TinyBlocks with { DrainTimeout = TimeSpan.FromSeconds(30), Time = time };
        await using var ctx = await AcquireAsync(new InMemoryCellLeaseStore(), options);
        _ = (await ctx.BeginWriteAsync(3, Ct))!.Value;             // hiç tamamlanmayan yazı

        var renewing = ctx.BeginWriteAsync(2, Ct).AsTask();
        await Task.Delay(50, Ct);
        Assert.False(renewing.IsCompleted);

        time.Advance(TimeSpan.FromSeconds(31));
        Assert.Null(await renewing);
        Assert.False(ctx.IsOwned);
    }

    [Fact]
    public async Task Acquire_failure_does_not_create_a_context()
    {
        var store = new FaultInjectingCellLeaseStore(new InMemoryCellLeaseStore());
        store.InjectNext(Fault.LostBeforeCommit, Fault.LostBeforeCommit, Fault.LostBeforeCommit);
        Assert.Null(await CellContext.AcquireAsync(Cell, store, () => Empty, null, Ct));
    }

    [Fact]
    public async Task Different_epochs_never_share_task_ids()
    {
        await using var ctx = await AcquireAsync(new InMemoryCellLeaseStore());
        var a = (await ctx.BeginWriteAsync(3, Ct))!.Value;
        await ctx.CompleteWriteAsync(a, outcomeKnown: false);
        var b = (await ctx.BeginWriteAsync(3, Ct))!.Value;
        Assert.True(b.Start >= a.End);
        Assert.NotEqual(a.Epoch, b.Epoch);
    }

    [Fact]
    public async Task Alarm_reader_cannot_pass_an_uncommitted_alarm()
    {
        // Doğruluk kuralı 2: commit'i bekleyen yazının alarmı, zamanı geçmiş olsa da okuyucuyu tutar.
        var now = new DateTimeOffset(2026, 11, 28, 12, 0, 0, TimeSpan.Zero);
        await using var ctx = await AcquireAsync(new InMemoryCellLeaseStore());
        var ticket = (await ctx.BeginWriteAsync(2, now.AddMinutes(-5), Ct))!.Value;

        var held = await ctx.AdvanceAlarmReadLimitAsync(now, Ct);
        Assert.Equal(new QueueKey(now.AddMinutes(-5).UtcTicks, 0), held);

        await ctx.CompleteWriteAsync(ticket, outcomeKnown: true);
        Assert.Equal(new QueueKey(now.UtcTicks + 1, 0), await ctx.AdvanceAlarmReadLimitAsync(now, Ct));
    }

    [Fact]
    public async Task Alarm_written_behind_the_reader_is_moved_forward()
    {
        var now = new DateTimeOffset(2026, 11, 28, 12, 0, 0, TimeSpan.Zero);
        await using var ctx = await AcquireAsync(new InMemoryCellLeaseStore());
        var limit = (await ctx.AdvanceAlarmReadLimitAsync(now, Ct))!.Value;

        var ticket = (await ctx.BeginWriteAsync(2, now.AddHours(-1), Ct))!.Value;
        Assert.Equal(limit.FireAtTicks, ticket.AlarmFloorTicks);
        Assert.Equal(new QueueKey(limit.FireAtTicks, 0), ticket.AlarmMinKey);
        await ctx.CompleteWriteAsync(ticket, outcomeKnown: true);
    }

    [Fact]
    public async Task Alarm_read_limit_never_moves_back()
    {
        var now = new DateTimeOffset(2026, 11, 28, 12, 0, 0, TimeSpan.Zero);
        await using var ctx = await AcquireAsync(new InMemoryCellLeaseStore());
        var first = await ctx.AdvanceAlarmReadLimitAsync(now, Ct);
        Assert.Equal(first, await ctx.AdvanceAlarmReadLimitAsync(now.AddMinutes(-10), Ct)); // saat geri gitti
        var ticket = (await ctx.BeginWriteAsync(1, Ct))!.Value; // alarmsız yazı alarm okuyucusunu tutmaz
        Assert.Null(ticket.AlarmMinKey);
        Assert.Equal(new QueueKey(now.AddSeconds(1).UtcTicks + 1, 0), await ctx.AdvanceAlarmReadLimitAsync(now.AddSeconds(1), Ct));
        await ctx.CompleteWriteAsync(ticket, outcomeKnown: true);
    }

    /// <summary>Bir sonraki kira yazısını, test serbest bırakana kadar bekleten store.</summary>
    private sealed class BlockingLeaseStore(ICellLeaseStore inner) : ICellLeaseStore
    {
        private readonly TaskCompletionSource _started = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private TaskCompletionSource? _gate;

        // Bekletilen yazının kapısı ayrı tutulur: UpdateAsync _gate'i "bir sonraki yazı" için temizlediğinde
        // Release yine aynı kapıyı açabilmeli (aksi halde yazı sonsuza kadar bekler).
        private TaskCompletionSource? _held;

        public Task UpdateStarted => _started.Task;

        public void BlockNextUpdate() => _gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        public void Release() => (_held ?? _gate)?.TrySetResult();

        public ValueTask<CellLease> GetOrCreateAsync(CellId cell, Func<Blob> initialState, CancellationToken ct) =>
            inner.GetOrCreateAsync(cell, initialState, ct);

        public async ValueTask<LeaseResult> UpdateAsync(CellId cell, Epoch expected, Epoch nextEpoch, Guid owner, Blob state, CancellationToken ct)
        {
            if (_gate is { } gate)
            {
                _gate = null;
                _held = gate;
                _started.TrySetResult();
                await gate.Task;
                ct.ThrowIfCancellationRequested(); // çağıranın iptali buraya ulaşsaydı yazı düşerdi
            }
            return await inner.UpdateAsync(cell, expected, nextEpoch, owner, state, ct);
        }

        public ValueTask<LeaseResult> AssertLeaseAsync(CellId cell, Epoch expected, Guid owner, CancellationToken ct) =>
            inner.AssertLeaseAsync(cell, expected, owner, ct);
    }
}
