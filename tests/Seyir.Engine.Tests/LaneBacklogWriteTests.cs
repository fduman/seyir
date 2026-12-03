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

        public ValueTask<IReadOnlyList<LaneTask>> ReadAsync(LaneKey lane, long afterTaskNo, int limit, CancellationToken ct) =>
            inner.ReadAsync(lane, afterTaskNo, limit, ct);

        public async ValueTask<bool> CompleteAsync(LaneKey lane, Epoch epoch, IReadOnlyCollection<long> taskNos, CancellationToken ct)
        {
            await DeleteGate.Task.WaitAsync(ct);
            if (DeleteFails)
            {
                throw new InvalidOperationException("store unavailable");
            }
            lock (Deletes)
            {
                Deletes.Add([.. taskNos]);
            }
            return await inner.CompleteAsync(lane, epoch, taskNos, ct);
        }

        public ValueTask<int> DeleteRealmAsync(RealmId realm, int limit, CancellationToken ct) => inner.DeleteRealmAsync(realm, limit, ct);
    }

    private static DispatchRecord Record(string flowId) => new()
    {
        RealmId = Realm.ToString(),
        FlowId = flowId,
        RunId = Guid.NewGuid().ToString(),
        TaskQueue = "orders",
        Step = new StepDispatch { ScheduledEventId = 5, Attempt = 1 },
    };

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
        Assert.Single(await store.ReadAsync(Key, long.MinValue, 10, Ct)); // henüz silinmedi
        Assert.Equal(["a"], starter.Started);

        store.DeleteGate.SetResult();
        await WaitForAsync(() => store.ReadAsync(Key, long.MinValue, 10, Ct).AsTask().Result.Count == 0);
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

        await WaitForAsync(() => store.ReadAsync(Key, long.MinValue, 10, Ct).AsTask().Result.Count == 0);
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
        Assert.Equal(6, (await store.ReadAsync(Key, long.MinValue, 10, Ct)).Count);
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
        await WaitForAsync(() => store.ReadAsync(Key, long.MinValue, 10, Ct).AsTask().Result.Count == 0);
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
        Assert.Equal(["a"], (await store.ReadAsync(Key, long.MinValue, 10, Ct)).Select(t => FlowCodec.Decode(t.Payload, DispatchRecord.Parser).FlowId));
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
        await WaitForAsync(() => store.ReadAsync(Key, long.MinValue, 10, Ct).AsTask().Result.Count == 0); // "a" yine silinir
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
        Assert.Equal(3, (await store.ReadAsync(Key, long.MinValue, 10, Ct)).Count);
    }
}
