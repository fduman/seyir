using Seyir.Testing;
using Seyir.Core;
using Seyir.Core.Flows;
using Seyir.Core.Lanes;
using Seyir.Core.Ports;
using Seyir.Protocol.Persistence;

namespace Seyir.Engine.Tests;

/// <summary>Backlog yazı yolu: teslim edilen işin silinmesi poll'u bekletmez, aynı anda gelen işler tek yazıda eklenir.</summary>
public sealed class LaneBacklogWriteTests
{
    private static readonly RealmId Realm = new(Guid.Parse("2a3b4c5d-6e7f-4081-9203-a4b5c6d7e8f9"));
    private static readonly LaneKey Key = new(Realm, "orders", LaneKind.Step);
    private static readonly TimeSpan LongPoll = TimeSpan.FromSeconds(10);

    private sealed record Started(FlowRef Flow) : StartedTask(Flow);

    /// <summary>Her işi başlatır; <see cref="Stale"/>'deki akışlar bayattır.</summary>
    private sealed class Starter : ITaskStarter
    {
        public HashSet<string> Stale { get; } = [];
        public List<string> Started { get; } = [];

        public ValueTask<StartedTask?> TryStartAsync(DispatchRecord record, PollRequest poll, CancellationToken ct)
        {
            lock (Started)
            {
                Started.Add(record.FlowId);
            }
            return ValueTask.FromResult<StartedTask?>(Stale.Contains(record.FlowId) ? null
                : new Started(new FlowRef(Realm, record.FlowId, Guid.Parse(record.RunId))));
        }
    }

    /// <summary>Gerçek store'un önünde: silmeleri kapıda bekletebilir, yazı çağrılarını sayar.</summary>
    private sealed class GatedStore(ILaneStore inner) : ILaneStore
    {
        public TaskCompletionSource DeleteGate { get; set; } = CompletedGate();
        public TaskCompletionSource AppendGate { get; set; } = CompletedGate();
        public int Appends;
        public List<long[]> Deletes { get; } = [];
        public volatile bool DeleteFails;
        public volatile bool LoseNextAppend;

        private static TaskCompletionSource CompletedGate()
        {
            var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            gate.SetResult();
            return gate;
        }

        public ValueTask<Epoch> AcquireAsync(LaneKey lane, CancellationToken ct) => inner.AcquireAsync(lane, ct);

        public async ValueTask<bool> AppendAsync(LaneKey lane, Epoch epoch, IReadOnlyList<LaneTask> tasks, CancellationToken ct)
        {
            Interlocked.Increment(ref Appends);
            await AppendGate.Task.WaitAsync(ct);
            if (LoseNextAppend)
            {
                LoseNextAppend = false;
                return false; // başka bir sahip devraldı gibi
            }
            return await inner.AppendAsync(lane, epoch, tasks, ct);
        }

        public ValueTask<IReadOnlyList<LaneTask>> ReadAsync(LaneKey lane, short subqueue, LaneCursor after, int limit, CancellationToken ct) =>
            inner.ReadAsync(lane, subqueue, after, limit, ct);

        public async ValueTask<bool> CompleteAsync(LaneKey lane, Epoch epoch, IReadOnlyCollection<LaneTaskId> taskNos, CancellationToken ct)
        {
            await DeleteGate.Task.WaitAsync(ct);
            if (DeleteFails)
            {
                throw new InvalidOperationException("store unavailable");
            }
            lock (Deletes)
            {
                Deletes.Add([.. taskNos.Select(t => t.TaskNo)]);
            }
            return await inner.CompleteAsync(lane, epoch, taskNos, ct);
        }

        public ValueTask<int> DeleteRealmAsync(RealmId realm, int limit, CancellationToken ct) => inner.DeleteRealmAsync(realm, limit, ct);
    }

    private static DispatchRecord Record(string flowId, int priority = 0) => new()
    {
        RealmId = Realm.ToString(),
        FlowId = flowId,
        RunId = Guid.NewGuid().ToString(),
        TaskQueue = "orders",
        Step = new StepDispatch { ScheduledEventId = 5, Attempt = 1 },
        Priority = priority == 0 ? null : new Temporalio.Api.Common.V1.Priority { PriorityKey = priority },
    };

    private static DispatchRecord FairRecord(string flowId, string key, float weight = 0)
    {
        var record = Record(flowId);
        record.Priority = new Temporalio.Api.Common.V1.Priority { FairnessKey = key, FairnessWeight = weight };
        return record;
    }

    /// <summary>İstenen flow'ların sahibine ulaşılamıyormuş gibi davranan başlatıcı.</summary>
    private sealed class UnreachableStarter : ITaskStarter
    {
        public HashSet<string> Unreachable { get; } = [];
        public List<string> Started { get; } = [];

        public ValueTask<StartedTask?> TryStartAsync(DispatchRecord record, PollRequest poll, CancellationToken ct)
        {
            var flow = new FlowRef(Realm, record.FlowId, Guid.Parse(record.RunId));
            lock (Started)
            {
                if (Unreachable.Contains(record.FlowId))
                {
                    throw new TaskStartUnavailableException(flow);
                }
                Started.Add(record.FlowId);
            }
            return ValueTask.FromResult<StartedTask?>(new Started(flow));
        }
    }

    private static async Task<string> PollFlowAsync(Lane lane) =>
        Assert.IsType<Started>(await lane.PollAsync(Poll(), LongPoll, Ct).AsTask().WaitAsync(TimeSpan.FromSeconds(5), Ct)).Flow.FlowId;

    [Fact]
    public async Task Backlog_is_handed_out_by_priority_then_arrival()
    {
        var store = new StickyLaneStore();
        using var lane = new Lane(Key, store, new Starter(), new LaneOptions { MaxInMemoryBacklog = 2 });
        foreach (var (id, key) in new[] { ("a", 5), ("b", 0), ("c", 5), ("d", 1), ("e", 5) })
        {
            await lane.OfferAsync(Record(id, key), Ct); // poller yok: backlog (bellekte en çok 2, kalanı store'da)
        }
        Assert.Equal("d", await PollFlowAsync(lane));
        Assert.Equal("b", await PollFlowAsync(lane));
        Assert.Equal("a", await PollFlowAsync(lane));

        await lane.OfferAsync(Record("f", 2), Ct); // okunduktan sonra gelen daha öncelikli iş öne geçer
        Assert.Equal("f", await PollFlowAsync(lane));
        Assert.Equal("c", await PollFlowAsync(lane));
        Assert.Equal("e", await PollFlowAsync(lane));

        var described = lane.Describe(new Dictionary<short, long>());
        Assert.Equal(new short[] { 1, 2, 3, 5 }, described.Levels.Select(l => l.Level));
        Assert.All(described.Levels, l => Assert.True(l.AddRate > 0 && l.DispatchRate > 0));
    }

    [Fact]
    public async Task With_fairness_keys_share_a_level_by_their_weights()
    {
        using var lane = new Lane(Key, new StickyLaneStore(), new Starter(), new LaneOptions { Fairness = true });
        foreach (var id in new[] { "x1", "x2", "x3", "x4" })
        {
            await lane.OfferAsync(FairRecord(id, "x"), Ct); // pass 1000, 2000, 3000, 4000
        }
        foreach (var id in new[] { "y1", "y2", "y3", "y4" })
        {
            await lane.OfferAsync(FairRecord(id, "y", weight: 2), Ct); // pass 500, 1000, 1500, 2000
        }
        var order = new List<string>();
        for (int i = 0; i < 8; i++)
        {
            order.Add(await PollFlowAsync(lane));
        }
        Assert.Equal(["y1", "x1", "y2", "y3", "x2", "y4", "x3", "x4"], order);
    }

    [Fact]
    public async Task With_fairness_a_new_key_written_below_the_read_position_is_handed_out_in_its_turn()
    {
        var store = new StickyLaneStore();
        using var lane = new Lane(Key, store, new Starter(), new LaneOptions { Fairness = true, MaxInMemoryBacklog = 2 });
        foreach (var id in new[] { "x1", "x2", "x3", "x4" })
        {
            await lane.OfferAsync(FairRecord(id, "x"), Ct);
        }
        Assert.Equal("x1", await PollFlowAsync(lane)); // bellekte x2 ve x3, okuma konumu x3'te
        await lane.OfferAsync(FairRecord("z1", "z"), Ct); // pass = base (x2'ninki): konumun altında, bellek dolu
        Assert.Equal(["x2", "z1", "x3", "x4"], [await PollFlowAsync(lane), await PollFlowAsync(lane), await PollFlowAsync(lane), await PollFlowAsync(lane)]);
    }

    [Fact]
    public async Task With_fairness_a_new_owner_does_not_put_a_keys_new_task_before_its_old_ones()
    {
        var store = new StickyLaneStore();
        using (var first = new Lane(Key, store, new Starter(), new LaneOptions { Fairness = true }))
        {
            foreach (var id in new[] { "a1", "a2", "a3" })
            {
                await first.OfferAsync(FairRecord(id, "a"), Ct);
            }
        }
        using var lane = new Lane(Key, store, new Starter(), new LaneOptions { Fairness = true });
        await lane.OfferAsync(FairRecord("b1", "b"), Ct);
        await lane.OfferAsync(FairRecord("a4", "a"), Ct);
        Assert.Equal(["a1", "a2", "a3"], [await PollFlowAsync(lane), await PollFlowAsync(lane), await PollFlowAsync(lane)]);
        Assert.Equal(["b1", "a4"], [await PollFlowAsync(lane), await PollFlowAsync(lane)]);
    }

    [Fact]
    public async Task Until_every_node_knows_priorities_tasks_are_written_to_the_default_level_in_arrival_order()
    {
        // Küme biçimi öncelik sırasını desteklemiyor (eski sürüm düğüm var): seviye ve pass yazılmaz, sıra geliş sırası.
        bool enabled = false;
        var store = new StickyLaneStore();
        using var lane = new Lane(Key, store, new Starter(), new LaneOptions { Fairness = true, PriorityEnabled = () => enabled });
        await lane.OfferAsync(Record("low", 5), Ct);
        await lane.OfferAsync(FairRecord("fair", "x", 3), Ct);
        await lane.OfferAsync(Record("high", 1), Ct);
        var stored = await store.ReadAsync(Key, 1, LaneCursor.Start, 10, Ct);
        Assert.All(stored, t => Assert.Equal((LaneSubqueues.Default, 0L), (t.Subqueue, t.Pass)));
        Assert.Equal(["low", "fair", "high"], [await PollFlowAsync(lane), await PollFlowAsync(lane), await PollFlowAsync(lane)]);

        // Düzey gelince (contract adımı) sıralama kendiliğinden açılır.
        enabled = true;
        await lane.OfferAsync(Record("low2", 5), Ct);
        await lane.OfferAsync(Record("high2", 1), Ct);
        Assert.Equal(["high2", "low2"], [await PollFlowAsync(lane), await PollFlowAsync(lane)]);
    }

    [Fact]
    public async Task Waiting_unreachable_tasks_do_not_hide_the_ready_tasks_behind_them_in_the_store()
    {
        // Bellekte yalnızca bekletilen işler kalınca arkalarındaki işler store'dan okunur; poll boşa dönmez, bekletmenin
        // bitmesini de beklemez.
        var starter = new UnreachableStarter { Unreachable = { "u1", "u2" } };
        using var lane = new Lane(Key, new StickyLaneStore(), starter,
            new LaneOptions { BacklogReadBatch = 2, UnavailableRetryDelay = TimeSpan.FromMinutes(1) });
        foreach (var (id, key) in new[] { ("u1", 0), ("u2", 0), ("r1", 0), ("y1", 4) })
        {
            await lane.OfferAsync(Record(id, key), Ct);
        }
        var poll = lane.PollAsync(Poll(), LongPoll, Ct).AsTask();
        Assert.Equal("r1", Assert.IsType<Started>(await poll.WaitAsync(TimeSpan.FromSeconds(5), Ct)).Flow.FlowId);
        Assert.Equal("y1", await PollFlowAsync(lane));
    }

    [Fact]
    public async Task An_unreachable_high_priority_task_does_not_hold_back_the_rest()
    {
        var starter = new UnreachableStarter { Unreachable = { "x" } };
        using var lane = new Lane(Key, new StickyLaneStore(), starter, new LaneOptions { UnavailableRetryDelay = TimeSpan.FromMilliseconds(300) });
        await lane.OfferAsync(Record("x", 1), Ct);
        await lane.OfferAsync(Record("y", 4), Ct);
        await lane.OfferAsync(Record("z", 4), Ct);

        Assert.Equal("y", await PollFlowAsync(lane)); // x denenip sona alındı ve bekletiliyor
        Assert.Equal("z", await PollFlowAsync(lane));
        lock (starter.Started)
        {
            starter.Unreachable.Clear();
        }
        // Yalnız bekletilen iş kaldı: poll onun yeniden denenme anında uyanır.
        Assert.Equal("x", await PollFlowAsync(lane));
    }

    private static PollRequest Poll() => new("worker", Guid.NewGuid().ToString());

    private static async Task WaitForAsync(Func<bool> condition)
    {
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (!condition())
        {
            Assert.True(DateTime.UtcNow < deadline, "condition not met in time");
            await Task.Delay(10, Ct);
        }
    }

    [Fact]
    public async Task Delivering_a_backlog_task_does_not_wait_for_its_delete()
    {
        var store = new GatedStore(new StickyLaneStore());
        var starter = new Starter();
        using var lane = new Lane(Key, store, starter);
        await lane.OfferAsync(Record("a"), Ct); // poller yok: backlog
        store.DeleteGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        Assert.IsType<Started>(await lane.PollAsync(Poll(), LongPoll, Ct).AsTask().WaitAsync(TimeSpan.FromSeconds(5), Ct));
        Assert.Single(await store.ReadAllAsync(Key, 10, Ct)); // henüz silinmedi
        Assert.Equal(["a"], starter.Started);

        store.DeleteGate.SetResult();
        await WaitForAsync(() => store.ReadAllAsync(Key, 10, Ct).AsTask().Result.Count == 0);
    }

    [Fact]
    public async Task Deletes_of_delivered_and_stale_tasks_are_batched()
    {
        var store = new GatedStore(new StickyLaneStore());
        var starter = new Starter { Stale = { "b" } };
        using var lane = new Lane(Key, store, starter);
        foreach (string id in new[] { "a", "b", "c" })
        {
            await lane.OfferAsync(Record(id), Ct);
        }
        store.DeleteGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Assert.IsType<Started>(await lane.PollAsync(Poll(), LongPoll, Ct)); // a; silme kapıda bekler
        Assert.IsType<Started>(await lane.PollAsync(Poll(), LongPoll, Ct)); // b bayat, atlandı; c
        store.DeleteGate.SetResult();

        await WaitForAsync(() => store.ReadAllAsync(Key, 10, Ct).AsTask().Result.Count == 0);
        lock (store.Deletes)
        {
            Assert.Equal(3, store.Deletes.Sum(d => d.Length));
            Assert.True(store.Deletes.Count <= 2); // ilki tek başına, kapıda bekleyenler birlikte
        }
    }

    [Fact]
    public async Task Concurrent_offers_without_a_poller_are_written_together()
    {
        var store = new GatedStore(new StickyLaneStore());
        using var lane = new Lane(Key, store, new Starter());
        store.AppendGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var first = lane.OfferAsync(Record("a"), Ct).AsTask(); // yazar olur, kapıda bekler
        await WaitForAsync(() => Volatile.Read(ref store.Appends) == 1);
        var rest = Enumerable.Range(0, 5).Select(i => lane.OfferAsync(Record($"r{i}"), Ct).AsTask()).ToList();
        Assert.DoesNotContain(rest, t => t.IsCompleted); // yazar bitirmeden kalıcı sayılmaz
        store.AppendGate.SetResult();
        await Task.WhenAll([first, .. rest]);

        Assert.Equal(2, store.Appends); // ilki tek, bekleyen beşi tek yazıda
        Assert.Equal(6, (await store.ReadAllAsync(Key, 10, Ct)).Count);
    }

    [Fact]
    public async Task A_delivered_task_read_again_before_its_delete_is_not_delivered_twice()
    {
        var store = new GatedStore(new StickyLaneStore());
        var starter = new Starter();
        using var lane = new Lane(Key, store, starter);
        await lane.OfferAsync(Record("a"), Ct);
        store.DeleteFails = true;
        Assert.IsType<Started>(await lane.PollAsync(Poll(), LongPoll, Ct)); // silme başarısız: bekliyor

        // Lane sıfırlanır (yazı reddedildi) ve backlog store'dan baştan okunur: "a" hâlâ orada.
        store.LoseNextAppend = true;
        await Assert.ThrowsAsync<LaneLostException>(() => lane.OfferAsync(Record("b"), Ct).AsTask());
        Assert.Null(await lane.PollAsync(Poll(), TimeSpan.FromMilliseconds(100), Ct));
        Assert.Equal(["a"], starter.Started);

        store.DeleteFails = false; // silici geri çekilip yeniden dener
        await WaitForAsync(() => store.ReadAllAsync(Key, 10, Ct).AsTask().Result.Count == 0);
    }

    [Fact]
    public async Task A_canceled_offer_still_queued_is_not_written_and_closing_fails_the_queued_ones()
    {
        var store = new GatedStore(new StickyLaneStore());
        var lane = new Lane(Key, store, new Starter());
        store.AppendGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var first = lane.OfferAsync(Record("a"), Ct).AsTask();
        await WaitForAsync(() => Volatile.Read(ref store.Appends) == 1);

        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var canceled = lane.OfferAsync(Record("c"), cancel.Token).AsTask();
        var queued = lane.OfferAsync(Record("q"), Ct).AsTask();
        await cancel.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => canceled);

        lane.Dispose(); // kuyruktaki iş kapanmış lane'e yazılmaz
        store.AppendGate.SetResult();
        await first;
        await Assert.ThrowsAsync<LaneUnavailableException>(() => queued);
        Assert.Equal(["a"], (await store.ReadAllAsync(Key, 10, Ct)).Select(t => FlowCodec.Decode(t.Payload, DispatchRecord.Parser).FlowId));
    }

    [Fact]
    public async Task Deletes_do_not_wait_for_a_slow_append()
    {
        var store = new GatedStore(new StickyLaneStore());
        using var lane = new Lane(Key, store, new Starter());
        await lane.OfferAsync(Record("a"), Ct);
        store.DeleteGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Assert.IsType<Started>(await lane.PollAsync(Poll(), LongPoll, Ct)); // silme kapıda

        store.AppendGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var slow = lane.OfferAsync(Record("b"), Ct).AsTask(); // yazar _io'yu tutarak kapıda bekler
        await WaitForAsync(() => Volatile.Read(ref store.Appends) == 2);
        store.DeleteGate.SetResult();
        await WaitForAsync(() => store.ReadAllAsync(Key, 10, Ct).AsTask().Result.Count == 0); // "a" yine silinir
        Assert.False(slow.IsCompleted);
        store.AppendGate.SetResult();
        await slow;
    }

    [Fact]
    public async Task A_full_append_queue_rejects_new_tasks()
    {
        var store = new GatedStore(new StickyLaneStore());
        using var lane = new Lane(Key, store, new Starter(), new LaneOptions { MaxPendingAppends = 2 });
        store.AppendGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var writing = lane.OfferAsync(Record("a"), Ct).AsTask(); // yazıma alındı: kuyrukta değil
        await WaitForAsync(() => Volatile.Read(ref store.Appends) == 1);
        var queued = new[] { lane.OfferAsync(Record("b"), Ct).AsTask(), lane.OfferAsync(Record("c"), Ct).AsTask() };

        await Assert.ThrowsAsync<LaneBusyException>(() => lane.OfferAsync(Record("d"), Ct).AsTask());
        var described = lane.Describe(0); // teşhis: reddedilen iş sayılır
        Assert.Equal(1, described.BusyTotal);
        Assert.True(described.BusyRate > 0);
        store.AppendGate.SetResult();
        await Task.WhenAll([writing, .. queued]);
        Assert.Equal(3, (await store.ReadAllAsync(Key, 10, Ct)).Count);
    }
}
