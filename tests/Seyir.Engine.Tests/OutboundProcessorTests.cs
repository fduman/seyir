using System.Collections.Concurrent;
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
/// Giden çağrı kuyruğunun kayan penceresi, sahte hedeflerle: yavaş hedef hızlıyı bekletmez, hata pencereyi durdurmaz, kota,
/// kesici, erteleme, park, açıklık sınırı ve sahiplik değişimi.
/// </summary>
public sealed class OutboundProcessorTests : IAsyncLifetime
{
    private static readonly CellId Cell = new(1);
    private const string Realm = "3d4e5f6a7b8c4d9e8f0a1b2c3d4e5f60";

    private SqliteDatabase _db = null!;
    private SqliteFlowStore _flows = null!;
    private SqliteCellQueueStore _queue = null!;
    private CellContext _cell = null!;

    public async ValueTask InitializeAsync()
    {
        _db = new SqliteDatabase($"Data Source=outbound-{Guid.NewGuid():N};Mode=Memory;Cache=Shared");
        await using (var conn = await _db.OpenAsync(Ct))
        await using (var session = new SqliteSchemaSession(conn))
        {
            var runner = new MigrationRunner(SqliteSchema.Steps, TimeProvider.System);
            await runner.MigrateAsync(session, runner.LatestVersion, contractGateOpen: true, Ct);
        }
        _flows = new SqliteFlowStore(_db);
        _queue = new SqliteCellQueueStore(_db);
        _cell = await AcquireAsync();
    }

    private async Task<CellContext> AcquireAsync() =>
        (await CellContext.AcquireAsync(Cell, new SqliteCellLeaseStore(_db), () => FlowCodec.Encode(new CellState()), null, Ct))!;

    public async ValueTask DisposeAsync()
    {
        await _cell.DisposeAsync();
        await _db.DisposeAsync();
    }

    /// <summary>Hedef başına <paramref name="count"/> çağrı yazar; flow kimliği "hedef-sıra".</summary>
    private async Task EnqueueAsync(string endpoint, int count, long inputBytes = 0)
    {
        var ticket = (await _cell.BeginWriteAsync(count, Ct))!.Value;
        var tasks = Enumerable.Range(0, count).Select(i => new QueuedTask(CellQueueKind.Outbound, new QueueKey(0, ticket.Start + i),
            FlowCodec.Encode(new OutboundRecord
            {
                RealmId = Realm, FlowId = $"{endpoint}-{i}", RunId = Guid.NewGuid().ToString(), EndpointId = endpoint, InputBytes = inputBytes,
                Start = new NexusCall { ScheduledEventId = 5, Attempt = 1 },
            }))).ToList();
        Assert.Equal(FlowWriteOutcome.Committed, await _flows.EnqueueAsync(Cell, ticket.Epoch, tasks, Ct));
        await _cell.CompleteWriteAsync(ticket, outcomeKnown: true);
        _cell.NoteQueued(tasks);
    }

    private async Task<int> QueueLengthAsync() =>
        (await _queue.ReadAsync(Cell, CellQueueKind.Outbound, QueueKey.Min, QueueKey.Max, 10_000, Ct)).Tasks.Count;

    private static async Task WaitUntilAsync(Func<Task<bool>> condition)
    {
        for (int i = 0; i < 1000 && !await condition(); i++)
        {
            await Task.Delay(10, Ct);
        }
        Assert.True(await condition());
    }

    private static Task WaitUntilAsync(Func<bool> condition) => WaitUntilAsync(() => Task.FromResult(condition()));

    /// <summary>Çalışan işleyici; dispose durdurur ve döngünün hatasız bittiğini doğrular.</summary>
    private sealed class Running(OutboundProcessor processor) : IAsyncDisposable
    {
        private readonly CancellationTokenSource _stop = new();
        private Task? _loop;

        public OutboundProcessor Processor => processor;

        public Running Start()
        {
            _loop = Task.Run(() => processor.RunAsync(_stop.Token));
            return this;
        }

        public async ValueTask DisposeAsync()
        {
            await _stop.CancelAsync();
            await _loop!.WaitAsync(TimeSpan.FromSeconds(10));
            _stop.Dispose();
        }
    }

    private Running Run(Target target, OutboundOptions? limits = null, INodeEvents? events = null, OutboundBreakers? breakers = null) =>
        new Running(new OutboundProcessor(_cell, _queue, target, breakers ?? new OutboundBreakers(TimeProvider.System), new QueueProcessorOptions
        {
            CompleteDelay = TimeSpan.Zero, ErrorDelay = TimeSpan.FromMilliseconds(10), MaxErrorDelay = TimeSpan.FromMilliseconds(10),
            MaxTaskAttempts = 2, MinParkAge = TimeSpan.Zero, Events = events ?? NullNodeEvents.Instance, Outbound = limits ?? new OutboundOptions(),
        })).Start();

    /// <summary>Sahte hedef: hedefe göre bekleyen, hata veren ya da cevaplayan çağrılar.</summary>
    private sealed class Target : IOutboundHandler
    {
        private readonly Lock _lock = new();
        private readonly Dictionary<string, int> _open = [];
        private readonly TaskCompletionSource _release = new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>Bu hedefin çağrıları <see cref="Release"/>'e kadar cevap beklemez.</summary>
        public string? Stuck { get; init; }

        public Func<OutboundRecord, OutboundResult> Answer { get; set; } = _ => OutboundResult.Answered;
        public ConcurrentQueue<string> Calls { get; } = new();
        public ConcurrentQueue<string> Answered { get; } = new();
        public ConcurrentQueue<(string Flow, OutboundDeferral Reason)> Deferred { get; } = new();
        public Dictionary<string, int> MaxOpen { get; } = [];

        public void Release() => _release.TrySetResult();

        public int OpenOf(string endpoint)
        {
            lock (_lock)
            {
                return _open.GetValueOrDefault(endpoint);
            }
        }

        public async ValueTask<OutboundResult> CallAsync(OutboundRecord record, CancellationToken ct)
        {
            lock (_lock)
            {
                int open = _open[record.EndpointId] = _open.GetValueOrDefault(record.EndpointId) + 1;
                MaxOpen[record.EndpointId] = Math.Max(open, MaxOpen.GetValueOrDefault(record.EndpointId));
            }
            Calls.Enqueue(record.FlowId);
            try
            {
                await (record.EndpointId == Stuck ? _release.Task.WaitAsync(ct) : Task.Delay(1, ct));
                var result = Answer(record);
                Answered.Enqueue(record.FlowId);
                return result;
            }
            finally
            {
                lock (_lock)
                {
                    _open[record.EndpointId]--;
                }
            }
        }

        public ValueTask<bool> DeferAsync(OutboundRecord record, OutboundDeferral reason, CancellationToken ct)
        {
            Deferred.Enqueue((record.FlowId, reason));
            return ValueTask.FromResult(true);
        }
    }

    [Fact]
    public async Task A_stuck_destination_does_not_hold_up_another_and_stays_within_its_quota()
    {
        await EnqueueAsync("slow", 40);
        await EnqueueAsync("fast", 100);
        var target = new Target { Stuck = "slow" };
        await using var run = Run(target);
        await WaitUntilAsync(() => target.Answered.Count == 100 && target.OpenOf("slow") == 32);

        await EnqueueAsync("fast", 20); // yavaş çağrılar açıkken gelen de işlenir
        run.Processor.Notify();
        await WaitUntilAsync(() => target.Answered.Count == 120);
        Assert.Equal(160, await QueueLengthAsync()); // baştaki çağrı sürerken hiçbir şey silinmez

        target.Release();
        await WaitUntilAsync(async () => await QueueLengthAsync() == 0);
        Assert.Equal(160, target.Calls.Count); // her çağrı bir kez
        Assert.Equal(32, target.MaxOpen["slow"]);
        Assert.Empty(target.Deferred);
    }

    [Fact]
    public async Task A_failing_call_is_retried_while_the_window_goes_on()
    {
        await EnqueueAsync("a", 50);
        int failures = 0;
        var target = new Target
        {
            Answer = r => r.FlowId == "a-0" && Interlocked.Increment(ref failures) <= 3 ? throw new TimeoutException("geçici") : OutboundResult.Answered,
        };
        await using var run = Run(target);
        await WaitUntilAsync(async () => await QueueLengthAsync() == 0);
        Assert.Equal(53, target.Calls.Count); // yalnızca hata veren yinelendi
    }

    [Fact]
    public async Task Tasks_beyond_the_destination_queue_are_deferred_to_an_alarm()
    {
        await EnqueueAsync("slow", 20);
        await EnqueueAsync("fast", 5);
        var target = new Target { Stuck = "slow" };
        await using var run = Run(target, new OutboundOptions { MaxOpenPerDestination = 2, MaxWaitingPerDestination = 8 });
        // Sayfa topluca alınır: 8'i sıraya girer, 12'si ertelenir.
        await WaitUntilAsync(() => target.Deferred.Count == 12 && target.Answered.Count == 5);
        Assert.All(target.Deferred, d => Assert.Equal(OutboundDeferral.QueueFull, d.Reason));
        target.Release();
        await WaitUntilAsync(async () => await QueueLengthAsync() == 0);
        Assert.Equal(13, target.Calls.Count);
    }

    [Fact]
    public async Task An_open_breaker_defers_the_destination_without_calling_it()
    {
        await EnqueueAsync("down", 30);
        var target = new Target { Answer = r => r.EndpointId == "down" ? OutboundResult.TargetFailed : OutboundResult.Answered };
        var breakers = new OutboundBreakers(TimeProvider.System);
        await using var run = Run(target, new OutboundOptions { MaxOpenPerDestination = 1 }, breakers: breakers);
        await WaitUntilAsync(async () => await QueueLengthAsync() == 0);
        Assert.Equal(6, target.Calls.Count);
        Assert.Equal(24, target.Deferred.Count);
        Assert.All(target.Deferred, d => Assert.Equal(OutboundDeferral.BreakerOpen, d.Reason));
        Assert.True(breakers.IsOpen(new OutboundDestination(Realm, "down")));

        await EnqueueAsync("up", 3);
        run.Processor.Notify();
        await WaitUntilAsync(() => target.Answered.Count == 9);
    }

    [Fact]
    public async Task Failures_that_never_reached_the_target_do_not_open_the_breaker()
    {
        await EnqueueAsync("a", 20);
        int failures = 0;
        var target = new Target
        {
            Answer = _ => Interlocked.Increment(ref failures) <= 15 ? throw new Seyir.Core.Lanes.LaneUnavailableException("lane taşınıyor") : OutboundResult.Answered,
        };
        await using var run = Run(target, new OutboundOptions { MaxOpenPerDestination = 1 });
        await WaitUntilAsync(async () => await QueueLengthAsync() == 0);
        Assert.Empty(target.Deferred);
        Assert.Equal(35, target.Calls.Count);
    }

    [Fact]
    public async Task An_unreachable_destination_at_the_head_moves_to_an_alarm_and_frees_the_window()
    {
        await EnqueueAsync("moved", 1);
        await EnqueueAsync("fast", 60);
        var target = new Target
        {
            Answer = r => r.EndpointId == "moved" ? throw new Seyir.Core.Lanes.LaneBusyException("lane dolu") : OutboundResult.Answered,
        };
        await using var run = Run(target, new OutboundOptions { MaxSpan = 10 });
        await WaitUntilAsync(async () => await QueueLengthAsync() == 0);
        Assert.Equal(OutboundProcessor.UnreachableAttempts, target.Calls.Count(c => c == "moved-0"));
        Assert.Equal([("moved-0", OutboundDeferral.Unreachable)], target.Deferred);
        Assert.Equal(60, target.Answered.Count);
    }

    [Fact]
    public async Task Losing_the_cell_in_the_only_open_call_ends_the_processor()
    {
        for (int i = 0; i < 50; i++)
        {
            await EnqueueAsync($"e{i}", 1);
            var cell = _cell;
            var target = new Target
            {
                Answer = _ =>
                {
                    cell.DisposeAsync().AsTask().GetAwaiter().GetResult(); // bırakılan cell: son çağrı kaybı bildirir, başka bildirim gelmez
                    return OutboundResult.CellLost;
                },
            };
            // Dışarıdan iptal yok: işleyici kendisi bitmeli.
            var processor = new OutboundProcessor(cell, _queue, target, new OutboundBreakers(TimeProvider.System));
            await processor.RunAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(10), Ct);
            Assert.Equal(0, processor.Open);
            _cell = await AcquireAsync();
        }
    }

    [Fact]
    public async Task Reading_stops_at_the_span_limit_until_the_oldest_call_ends()
    {
        await EnqueueAsync("slow", 1);
        await EnqueueAsync("fast", 30);
        var target = new Target { Stuck = "slow" };
        await using var run = Run(target, new OutboundOptions { MaxSpan = 10 });
        await WaitUntilAsync(() => target.Answered.Count == 9);
        await Task.Delay(100, Ct);
        Assert.Equal(9, target.Answered.Count);
        Assert.True(run.Processor.Lag.Behind > TimeSpan.Zero);
        target.Release();
        await WaitUntilAsync(async () => await QueueLengthAsync() == 0);
        Assert.Equal(31, target.Calls.Count);
        await WaitUntilAsync(() => run.Processor.Lag.Behind == TimeSpan.Zero);
    }

    [Fact]
    public async Task Open_inputs_stay_within_the_memory_budget_but_a_large_one_passes_alone()
    {
        await EnqueueAsync("a", 10, inputBytes: 40);
        await EnqueueAsync("b", 1, inputBytes: 500);
        var target = new Target();
        await using var run = Run(target, new OutboundOptions { MaxOpenInputBytes = 100 });
        await WaitUntilAsync(async () => await QueueLengthAsync() == 0);
        Assert.InRange(target.MaxOpen["a"], 1, 2);
        Assert.Equal(11, target.Calls.Count);
    }

    [Fact]
    public async Task A_poisoned_task_is_parked_once_others_worked_while_it_failed()
    {
        await EnqueueAsync("poison", 1);
        var target = new Target { Answer = r => r.EndpointId == "poison" ? throw new InvalidOperationException("zehirli") : OutboundResult.Answered };
        var events = new ParkCounter();
        await using var run = Run(target, events: events);
        await WaitUntilAsync(() => target.Calls.Count >= 5);
        Assert.Equal(0, events.Parked); // eşik doldu ama başka iş yok: sorunun onda olduğu belli değil
        await EnqueueAsync("a", 5);
        run.Processor.Notify();
        await WaitUntilAsync(async () => await QueueLengthAsync() == 0);
        Assert.Equal(1, events.Parked);
        Assert.Equal(5, target.Answered.Count);
        Assert.Single((await _queue.ReadAsync(Cell, ParkedQueueKind.Of(CellQueueKind.Outbound), QueueKey.Min, QueueKey.Max, 10, Ct)).Tasks);
    }

    [Fact]
    public async Task A_systemic_failure_parks_nothing()
    {
        await EnqueueAsync("a", 4);
        bool broken = true;
        var target = new Target { Answer = _ => Volatile.Read(ref broken) ? throw new InvalidOperationException("sistemik") : OutboundResult.Answered };
        var events = new ParkCounter();
        await using var run = Run(target, events: events);
        await WaitUntilAsync(() => target.Calls.Count >= 12);
        Volatile.Write(ref broken, false);
        await WaitUntilAsync(async () => await QueueLengthAsync() == 0);
        Assert.Equal(0, events.Parked);
        Assert.Equal(4, target.Answered.Count);
    }

    [Fact]
    public async Task A_new_owner_repeats_only_what_was_not_deleted()
    {
        await EnqueueAsync("fast", 3);
        await EnqueueAsync("slow", 1);
        var first = new Target { Stuck = "slow" };
        await using (Run(first))
        {
            await WaitUntilAsync(async () => await QueueLengthAsync() == 1 && first.OpenOf("slow") == 1);
        } // açık çağrı iptal edilir, durma beklenmez
        Assert.Equal(0, first.OpenOf("slow"));

        await _cell.DisposeAsync();
        _cell = await AcquireAsync();
        var second = new Target();
        await using var run = Run(second);
        await WaitUntilAsync(async () => await QueueLengthAsync() == 0);
        Assert.Equal(["slow-0"], second.Calls);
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
