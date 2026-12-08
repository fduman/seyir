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
/// Relay kuyruğunun sınırlı eşzamanlılığı (plan P9): aynı kaynak flow'un işleri (ör. aynı hedefe signal'ler) sırayla,
/// farklı kaynaklarınki aynı anda; sistemik hatada kimse park edilmez, zehirli iş park edilir.
/// </summary>
public sealed class RelayConcurrencyTests : IAsyncLifetime
{
    private static readonly CellId Cell = new(1);
    private static readonly RealmId Realm = new(Guid.Parse("3d4e5f6a-7b8c-4d9e-8f0a-1b2c3d4e5f60"));

    private SqliteDatabase _db = null!;
    private SqliteFlowStore _flows = null!;
    private SqliteCellQueueStore _queue = null!;
    private CellContext _cell = null!;

    public async ValueTask InitializeAsync()
    {
        _db = new SqliteDatabase($"Data Source=relay-concurrency-{Guid.NewGuid():N};Mode=Memory;Cache=Shared");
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

    /// <summary>(kaynak flow, başlatan olay) sırasıyla relay task'ları yazar.</summary>
    private async Task EnqueueAsync(params (string Flow, long Event)[] items)
    {
        var ticket = (await _cell.BeginWriteAsync(items.Length, Ct))!.Value;
        var tasks = items.Select((item, i) => new QueuedTask(CellQueueKind.Relay, new QueueKey(0, ticket.Start + i), FlowCodec.Encode(new RelayRecord
        {
            RealmId = Realm.Value.ToString("N"), FlowId = item.Flow, RunId = Guid.NewGuid().ToString(), InitiatedEventId = item.Event,
        }))).ToList();
        Assert.Equal(FlowWriteOutcome.Committed, await _flows.EnqueueAsync(Cell, ticket.Epoch, tasks, Ct));
        await _cell.CompleteWriteAsync(ticket, outcomeKnown: true);
        _cell.NoteQueued(tasks);
    }

    private async Task<int> QueueLengthAsync() =>
        (await _queue.ReadAsync(Cell, CellQueueKind.Relay, QueueKey.Min, QueueKey.Max, 100, Ct)).Tasks.Count;

    private static async Task WaitUntilAsync(Func<Task<bool>> condition)
    {
        for (int i = 0; i < 500 && !await condition(); i++)
        {
            await Task.Delay(10, Ct);
        }
        Assert.True(await condition());
    }

    private RelayProcessor NewProcessor(IRelayHandler handler, INodeEvents? events = null) => new(_cell, _queue, handler, new QueueProcessorOptions
    {
        RelayConcurrency = 4, CompleteDelay = TimeSpan.Zero, IdleDelay = TimeSpan.FromMilliseconds(20),
        ErrorDelay = TimeSpan.FromMilliseconds(10), MaxErrorDelay = TimeSpan.FromMilliseconds(10),
        MaxTaskAttempts = 2, MinParkAge = TimeSpan.Zero, Events = events ?? NullNodeEvents.Instance,
    });

    private sealed class RecordingHandler : IRelayHandler
    {
        private readonly Lock _lock = new();
        private readonly Dictionary<string, int> _active = [];
        private int _concurrent;

        public List<(string Flow, long Event)> Delivered { get; } = [];
        public int MaxConcurrent { get; private set; }
        public int MaxSameSource { get; private set; }
        public Func<RelayRecord, Exception?> Fail { get; set; } = _ => null;
        public int Attempts { get; private set; }

        public async ValueTask<bool> HandleAsync(RelayRecord record, CancellationToken ct)
        {
            lock (_lock)
            {
                Attempts++;
                _concurrent++;
                MaxConcurrent = Math.Max(MaxConcurrent, _concurrent);
                _active[record.FlowId] = _active.GetValueOrDefault(record.FlowId) + 1;
                MaxSameSource = Math.Max(MaxSameSource, _active[record.FlowId]);
            }
            try
            {
                await Task.Delay(5, ct);
                if (Fail(record) is { } error)
                {
                    throw error;
                }
                lock (_lock)
                {
                    Delivered.Add((record.FlowId, record.InitiatedEventId));
                }
                return true;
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

    private async Task RunUntilEmptyAsync(RelayProcessor relay, Func<Task>? whileRunning = null)
    {
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var loop = Task.Run(() => relay.RunAsync(stop.Token), Ct);
        if (whileRunning is not null)
        {
            await whileRunning();
        }
        await WaitUntilAsync(async () => await QueueLengthAsync() == 0);
        await stop.CancelAsync();
        await loop;
    }

    [Fact]
    public async Task Commands_of_one_source_are_delivered_in_order_and_sources_run_together()
    {
        await EnqueueAsync(("parent", 5), ("a", 5), ("parent", 6), ("b", 5), ("parent", 7), ("c", 5), ("d", 5));
        var handler = new RecordingHandler();
        await RunUntilEmptyAsync(NewProcessor(handler));

        Assert.Equal(7, handler.Delivered.Count);
        Assert.Equal(4, handler.MaxConcurrent);
        Assert.Equal(1, handler.MaxSameSource);
        Assert.Equal(new long[] { 5, 6, 7 }, handler.Delivered.Where(d => d.Flow == "parent").Select(d => d.Event));
    }

    [Fact]
    public async Task A_systemic_failure_parks_nothing()
    {
        await EnqueueAsync(("a", 1), ("b", 1), ("c", 1), ("d", 1));
        bool broken = true;
        var handler = new RecordingHandler { Fail = _ => Volatile.Read(ref broken) ? new InvalidOperationException("hedef düğüm hatası") : null };
        var events = new ParkCounter();
        await RunUntilEmptyAsync(NewProcessor(handler, events), async () =>
        {
            await WaitUntilAsync(() => Task.FromResult(handler.Attempts >= 12)); // eşik birkaç kez doldu
            Volatile.Write(ref broken, false);
        });
        Assert.Equal(0, events.Parked);
        Assert.Equal(4, handler.Delivered.Count);
    }

    [Fact]
    public async Task A_poisoned_command_is_parked_once_others_were_delivered_while_it_failed()
    {
        await EnqueueAsync(("poison", 1), ("b", 1), ("c", 1));
        var handler = new RecordingHandler { Fail = r => r.FlowId == "poison" ? new InvalidOperationException("zehirli") : null };
        var events = new ParkCounter();
        await RunUntilEmptyAsync(NewProcessor(handler, events));
        Assert.Equal(1, events.Parked);
        Assert.Equal(2, handler.Delivered.Count); // b ve c birer kez (yeniden teslim yok)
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
