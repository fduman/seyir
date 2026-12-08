using Microsoft.Extensions.Time.Testing;
using Seyir.Core;
using Seyir.Core.Cells;
using Seyir.Core.Flows;
using Seyir.Core.Ports;
using Seyir.Core.Queues;
using Seyir.Persistence;
using Seyir.Persistence.Sqlite;
using Seyir.Protocol.Persistence;

namespace Seyir.Engine.Tests;

/// <summary>
/// Dispatch kuyruğunun sınırlı eşzamanlılığı (plan P9): farklı flow'ların task'ları aynı anda, aynı flow'unkiler sırayla;
/// silme yalnızca baştan kesintisiz bitenler üzerinden; hata sonrası ileride bitenler yeniden işlenmez; zehirli task park
/// edilir.
/// </summary>
public sealed class DispatchConcurrencyTests : IAsyncLifetime
{
    private static readonly CellId Cell = new(1);
    private static readonly RealmId Realm = new(Guid.Parse("2c3d4e5f-6a7b-4c8d-9e0f-1a2b3c4d5e6f"));

    private readonly FakeTimeProvider _time = new(new DateTimeOffset(2026, 12, 8, 9, 0, 0, TimeSpan.Zero));
    private SqliteDatabase _db = null!;
    private SqliteFlowStore _flows = null!;
    private SqliteCellQueueStore _queue = null!;
    private CellContext _cell = null!;

    public async ValueTask InitializeAsync()
    {
        _db = new SqliteDatabase($"Data Source=dispatch-concurrency-{Guid.NewGuid():N};Mode=Memory;Cache=Shared");
        await using (var conn = await _db.OpenAsync(Ct))
        await using (var session = new SqliteSchemaSession(conn))
        {
            var runner = new MigrationRunner(SqliteSchema.Steps, TimeProvider.System);
            await runner.MigrateAsync(session, runner.LatestVersion, contractGateOpen: true, Ct);
        }
        _flows = new SqliteFlowStore(_db);
        _queue = new SqliteCellQueueStore(_db);
        _cell = (await CellContext.AcquireAsync(Cell, new SqliteCellLeaseStore(_db), () => FlowCodec.Encode(new CellState()), null, Ct))!;
    }

    public async ValueTask DisposeAsync()
    {
        await _cell.DisposeAsync();
        await _db.DisposeAsync();
    }

    /// <summary>Verilen flow'ların dispatch task'larını sırayla (bu sırada) kuyruğa yazar.</summary>
    private async Task EnqueueAsync(params string[] flows)
    {
        var ticket = (await _cell.BeginWriteAsync(flows.Length, Ct))!.Value;
        var tasks = flows.Select((flow, i) => new QueuedTask(CellQueueKind.Dispatch, new QueueKey(0, ticket.Start + i), FlowCodec.Encode(new DispatchRecord
        {
            RealmId = Realm.Value.ToString("N"),
            FlowId = flow,
            RunId = Guid.NewGuid().ToString(),
            TaskQueue = "orders",
            Turn = new TurnDispatch { ScheduledEventId = 2 + i, Attempt = 1 },
        }))).ToList();
        Assert.Equal(FlowWriteOutcome.Committed, await _flows.EnqueueAsync(Cell, ticket.Epoch, tasks, Ct));
        await _cell.CompleteWriteAsync(ticket, outcomeKnown: true);
        _cell.NoteQueued(tasks);
    }

    private DispatchProcessor NewProcessor(IDispatchSink sink, int concurrency = 4, INodeEvents? events = null,
        Func<DispatchRecord, CancellationToken, ValueTask<bool>>? defer = null, TimeProvider? time = null) =>
        new(_cell, _queue, sink, new QueueProcessorOptions
        {
            DispatchConcurrency = concurrency, CompleteDelay = TimeSpan.Zero, IdleDelay = TimeSpan.FromMilliseconds(20),
            ErrorDelay = TimeSpan.FromMilliseconds(10), MaxErrorDelay = TimeSpan.FromMilliseconds(10),
            MaxTaskAttempts = 2, MinParkAge = TimeSpan.Zero, Events = events ?? NullNodeEvents.Instance,
            Time = time ?? TimeProvider.System,
        }, defer);

    /// <summary>Çözülemeyen içerikli bir dispatch task'ı yazar.</summary>
    private async Task EnqueueGarbageAsync()
    {
        var ticket = (await _cell.BeginWriteAsync(1, Ct))!.Value;
        var task = new QueuedTask(CellQueueKind.Dispatch, new QueueKey(0, ticket.Start), new Blob(new byte[] { 0xFF, 0xFF, 0xFF, 0x0F }, FlowCodec.Encode(new DispatchRecord()).Format));
        Assert.Equal(FlowWriteOutcome.Committed, await _flows.EnqueueAsync(Cell, ticket.Epoch, [task], Ct));
        await _cell.CompleteWriteAsync(ticket, outcomeKnown: true);
        _cell.NoteQueued([task]);
    }

    private async Task<int> QueueLengthAsync() =>
        (await _queue.ReadAsync(Cell, CellQueueKind.Dispatch, QueueKey.Min, QueueKey.Max, 100, Ct)).Tasks.Count;

    private static async Task WaitUntilAsync(Func<Task<bool>> condition)
    {
        for (int i = 0; i < 500 && !await condition(); i++)
        {
            await Task.Delay(10, Ct);
        }
        Assert.True(await condition());
    }

    /// <summary>Teslimleri kaydeder; flow başına kapı (açılana kadar bekletir) ve hata davranışı ayarlanabilir.</summary>
    private sealed class GatedSink : IDispatchSink
    {
        private readonly Lock _lock = new();
        private readonly Dictionary<string, TaskCompletionSource> _gates = [];
        private readonly Dictionary<string, int> _active = [];
        private int _concurrent;

        public List<(string Flow, long Event)> Started { get; } = [];
        public List<(string Flow, long Event)> Finished { get; } = [];
        public int MaxConcurrent { get; private set; }
        public int MaxSameFlow { get; private set; }
        public Func<DispatchRecord, int, Exception?> Fail { get; set; } = (_, _) => null; // (kayıt, kaçıncı deneme)
        private readonly Dictionary<(string, long), int> _attempts = [];

        public void Hold(string flow)
        {
            lock (_lock)
            {
                _gates[flow] = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            }
        }

        public void Release(string flow)
        {
            lock (_lock)
            {
                _gates.Remove(flow, out var gate);
                gate?.SetResult();
            }
        }

        public int Attempts(string flow)
        {
            lock (_lock)
            {
                return _attempts.Where(a => a.Key.Item1 == flow).Sum(a => a.Value);
            }
        }

        public async ValueTask DispatchAsync(DispatchRecord record, CancellationToken ct)
        {
            Task gate;
            int attempt;
            lock (_lock)
            {
                var key = (record.FlowId, record.Turn.ScheduledEventId);
                attempt = _attempts[key] = _attempts.GetValueOrDefault(key) + 1;
                Started.Add(key);
                _concurrent++;
                MaxConcurrent = Math.Max(MaxConcurrent, _concurrent);
                _active[record.FlowId] = _active.GetValueOrDefault(record.FlowId) + 1;
                MaxSameFlow = Math.Max(MaxSameFlow, _active[record.FlowId]);
                gate = _gates.TryGetValue(record.FlowId, out var g) ? g.Task : Task.CompletedTask;
            }
            try
            {
                await gate.WaitAsync(ct);
                await Task.Delay(5, ct); // uçuşta kalsın: eşzamanlılık görünsün
                if (Fail(record, attempt) is { } error)
                {
                    throw error;
                }
                lock (_lock)
                {
                    Finished.Add((record.FlowId, record.Turn.ScheduledEventId));
                }
            }
            finally
            {
                lock (_lock)
                {
                    _concurrent--;
                    _active[record.FlowId]--;
                }
            }
        }
    }

    private async Task RunUntilEmptyAsync(DispatchProcessor dispatch, Func<Task>? whileRunning = null)
    {
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var loop = Task.Run(() => dispatch.RunAsync(stop.Token), Ct);
        if (whileRunning is not null)
        {
            await whileRunning();
        }
        await WaitUntilAsync(async () => await QueueLengthAsync() == 0);
        await stop.CancelAsync();
        await loop;
    }

    [Fact]
    public async Task Different_flows_run_together_and_tasks_of_one_flow_run_in_order()
    {
        await EnqueueAsync("a", "b", "x", "c", "x", "d", "x", "e", "f", "g");
        var sink = new GatedSink();
        await RunUntilEmptyAsync(NewProcessor(sink, concurrency: 4));

        Assert.Equal(10, sink.Finished.Count);
        Assert.Equal(4, sink.MaxConcurrent); // pencere doldu ama aşılmadı
        Assert.Equal(1, sink.MaxSameFlow); // aynı flow'un task'ı aynı anda iki kez işlenmedi
        Assert.Equal(new long[] { 4, 6, 8 }, sink.Finished.Where(f => f.Flow == "x").Select(f => f.Event)); // sırası korundu
    }

    [Fact]
    public async Task Only_the_completed_prefix_is_deleted()
    {
        await EnqueueAsync("slow", "b", "c", "d");
        var sink = new GatedSink();
        sink.Hold("slow");
        await RunUntilEmptyAsync(NewProcessor(sink, concurrency: 4), async () =>
        {
            await WaitUntilAsync(() => Task.FromResult(sink.Finished.Count == 3)); // arkadakiler bitti
            await Task.Delay(100, Ct);
            Assert.Equal(4, await QueueLengthAsync()); // baştaki bitmedi: hiçbiri silinmedi
            sink.Release("slow");
        });
        Assert.Equal(4, sink.Finished.Count);
    }

    [Fact]
    public async Task Tasks_finished_ahead_of_a_failure_are_not_dispatched_again()
    {
        await EnqueueAsync("a", "bad", "c", "d", "e");
        var sink = new GatedSink { Fail = (r, attempt) => r.FlowId == "bad" && attempt == 1 ? new InvalidOperationException("geçici değil") : null };
        await RunUntilEmptyAsync(NewProcessor(sink, concurrency: 4));

        Assert.Equal(2, sink.Attempts("bad")); // hata, sonra başarı
        foreach (var flow in new[] { "a", "c", "d", "e" })
        {
            Assert.Equal(1, sink.Attempts(flow)); // ileride bitenler yeniden okununca atlandı
        }
    }

    [Fact]
    public async Task A_poisoned_task_is_parked_while_the_others_are_delivered_once()
    {
        await EnqueueAsync("poison", "b", "c", "d");
        var sink = new GatedSink { Fail = (r, _) => r.FlowId == "poison" ? new InvalidOperationException("zehirli") : null };
        var events = new ParkCounter();
        await RunUntilEmptyAsync(NewProcessor(sink, concurrency: 4, events));

        Assert.Equal(1, events.Parked);
        Assert.Equal(2, sink.Attempts("poison")); // MaxTaskAttempts
        // Zehirli task hata verirken başarılı oldukları için park kanıtıdırlar: yeniden teslim edilmediler.
        Assert.Equal(3, new[] { "b", "c", "d" }.Sum(sink.Attempts));
        Assert.Equal(0, await QueueLengthAsync());
    }

    [Fact]
    public async Task A_systemic_failure_parks_nothing()
    {
        await EnqueueAsync("a", "b", "c");
        bool broken = true;
        var sink = new GatedSink { Fail = (_, _) => Volatile.Read(ref broken) ? new InvalidOperationException("depo yok") : null };
        var events = new ParkCounter();
        await RunUntilEmptyAsync(NewProcessor(sink, concurrency: 4, events), async () =>
        {
            await WaitUntilAsync(() => Task.FromResult(sink.Attempts("a") >= 3)); // eşik birkaç kez doldu
            Volatile.Write(ref broken, false);
        });
        Assert.Equal(0, events.Parked);
        Assert.Equal(3, sink.Finished.Count);
    }

    [Fact]
    public async Task Two_poisoned_tasks_are_both_parked()
    {
        await EnqueueAsync("p1", "b", "p2", "c", "d");
        var sink = new GatedSink { Fail = (r, _) => r.FlowId is "p1" or "p2" ? new InvalidOperationException("zehirli") : null };
        var events = new ParkCounter();
        var dispatch = NewProcessor(sink, concurrency: 4, events);
        await RunUntilEmptyAsync(dispatch, async () =>
        {
            await WaitUntilAsync(() => Task.FromResult(events.Parked == 1)); // sıradaki ilk aday (p1), hangisi önce hata verse de
            // p2'nin arkasındakiler bitti: kanıt için yeni iş gerekir (sıralı yolda da tek kalan zehirli kanıtsız park edilmez).
            await EnqueueAsync("e");
            dispatch.Notify();
        });
        Assert.Equal(2, events.Parked);
    }

    [Fact]
    public async Task An_undecodable_task_is_parked_instead_of_blocking_the_queue()
    {
        await EnqueueGarbageAsync();
        await EnqueueAsync("b", "c");
        var sink = new GatedSink();
        var events = new ParkCounter();
        await RunUntilEmptyAsync(NewProcessor(sink, concurrency: 4, events));
        Assert.Equal(1, events.Parked);
        Assert.Equal(new[] { "b", "c" }, sink.Finished.Select(f => f.Flow).Distinct().Order());
        Assert.Equal(0, await QueueLengthAsync());
    }

    [Fact]
    public async Task An_unreachable_task_queue_counts_one_failure_per_outage_even_with_concurrent_tasks()
    {
        await EnqueueAsync("a", "b", "c", "d");
        var time = new FakeTimeProvider(new DateTimeOffset(2026, 12, 8, 9, 0, 0, TimeSpan.Zero));
        var sink = new GatedSink { Fail = (_, _) => new Seyir.Core.Lanes.LaneUnavailableException("sahip bilinmiyor") };
        int deferred = 0;
        var dispatch = NewProcessor(sink, concurrency: 4, defer: (_, _) => { Interlocked.Increment(ref deferred); return ValueTask.FromResult(true); }, time: time);
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var loop = Task.Run(() => dispatch.RunAsync(stop.Token), Ct);
        await WaitUntilAsync(async () => await QueueLengthAsync() == 0);
        int attempts = sink.Attempts("a") + sink.Attempts("b") + sink.Attempts("c") + sink.Attempts("d");
        Assert.Equal(4, Volatile.Read(ref deferred));

        // İlk kesintinin beklemesi 5 sn (eşzamanlı dört hata dört kez sayılsaydı 5 dk olurdu): 6 sn sonra yeniden denenir.
        time.Advance(TimeSpan.FromSeconds(6));
        await EnqueueAsync("e");
        dispatch.Notify();
        await WaitUntilAsync(async () => await QueueLengthAsync() == 0);
        Assert.Equal(1, sink.Attempts("e"));
        Assert.True(attempts <= 4);
        await stop.CancelAsync();
        await loop;
    }

    [Fact]
    public async Task Losing_the_cell_waits_for_tasks_in_flight_and_stops()
    {
        await EnqueueAsync("slow", "lost", "c");
        var sink = new GatedSink { Fail = (r, _) => r.FlowId == "lost" ? new Seyir.Core.Lanes.LaneUnavailableException("yok") : null };
        sink.Hold("slow");
        var dispatch = NewProcessor(sink, concurrency: 4, defer: (_, _) => ValueTask.FromResult(false)); // false: cell kaybedildi
        var loop = Task.Run(() => dispatch.RunAsync(Ct), Ct);
        await WaitUntilAsync(() => Task.FromResult(sink.Attempts("lost") == 1));
        await Task.Delay(50, Ct);
        Assert.False(loop.IsCompleted); // uçuştaki "slow" bekleniyor
        sink.Release("slow");
        await loop.WaitAsync(TimeSpan.FromSeconds(10), Ct); // döngü kendiliğinden durdu
        Assert.Contains(("slow", 2L), sink.Finished);
        Assert.True(await QueueLengthAsync() >= 1); // kaybedilen ve arkası kuyrukta (yeni sahip işler)
    }

    private sealed class ParkCounter : INodeEvents
    {
        private int _parked;

        public int Parked => Volatile.Read(ref _parked);

        public void TaskParked(CellId cell, CellQueueKind kind, QueueKey key, Exception error) => Interlocked.Increment(ref _parked);

        public void CellAcquired(CellId cell, Epoch epoch)
        {
        }

        public void CellLost(CellId cell, Epoch epoch)
        {
        }

        public void LeaseRenewalFailed(CellId cell, Epoch epoch, Exception? error)
        {
        }

        public void CellAcquireFailed(CellId cell, Exception error)
        {
        }

        public void QueueProcessorFailed(CellId cell, CellQueueKind kind, int consecutiveFailures, Exception error)
        {
        }

        public void MembershipChanged(string nodeId, IReadOnlyList<string> members)
        {
        }

        public void MembershipFailed(string nodeId, Exception error)
        {
        }
    }
}
