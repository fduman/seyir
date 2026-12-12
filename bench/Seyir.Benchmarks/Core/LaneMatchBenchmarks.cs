using BenchmarkDotNet.Attributes;
using Seyir.Core;
using Seyir.Core.Lanes;
using Seyir.Core.Ports;
using Seyir.Protocol.Persistence;

namespace Seyir.Benchmarks.Core;

/// <summary>
/// Eşleştiricinin kendi maliyeti (store ve motor sahte, bellek içi):
/// <list type="bullet">
/// <item><c>SyncMatch</c>: bekleyen bir long poll'a gelen iş, store'a yazılmadan verilir (yükte asıl yol).</item>
/// <item><c>BacklogMatch</c>: poller yokken gelen iş backlog'a yazılır, sonraki poll onu alır ve siler.</item>
/// </list>
/// </summary>
[MemoryDiagnoser]
[InProcess]
[BenchmarkCategory("Core")]
#pragma warning disable CA1001 // lane'i BenchmarkDotNet'in GlobalCleanup'ı kapatır
public class LaneMatchBenchmarks
#pragma warning restore CA1001
{
    private static readonly TimeSpan PollTimeout = TimeSpan.FromSeconds(30);

    private readonly PollRequest _poll = new("worker-1", "poll-1");
    private readonly DispatchRecord _record = new()
    {
        RealmId = BenchData.Realm.ToString(),
        FlowId = "order-1",
        RunId = Guid.NewGuid().ToString(),
        TaskQueue = "orders",
        Turn = new TurnDispatch(),
    };
    private Lane _lane = null!;

    [GlobalSetup]
    public void Setup() =>
        _lane = new Lane(new LaneKey(BenchData.Realm, "orders", LaneKind.Turn), new MemoryLaneStore(), new Starter());

    [GlobalCleanup]
    public void Cleanup() => _lane.Dispose();

    [Benchmark]
    public async Task<StartedTask?> SyncMatchAsync()
    {
        var poll = _lane.PollAsync(_poll, PollTimeout, default); // poller bekler
        await _lane.OfferAsync(_record, default);
        return await poll;
    }

    [Benchmark]
    public async Task<StartedTask?> BacklogMatchAsync()
    {
        await _lane.OfferAsync(_record, default); // poller yok: backlog
        return await _lane.PollAsync(_poll, PollTimeout, default);
    }

    private sealed record Started(FlowRef Flow) : StartedTask(Flow);

    private sealed class Starter : ITaskStarter
    {
        private readonly StartedTask _started = new Started(new FlowRef(BenchData.Realm, "order-1", Guid.Empty));

        public ValueTask<StartedTask?> TryStartAsync(DispatchRecord record, PollRequest poll, CancellationToken ct) =>
            ValueTask.FromResult<StartedTask?>(_started);
    }

    /// <summary>Tek lane'lik bellek içi store; epoch her zaman tutar.</summary>
    private sealed class MemoryLaneStore : ILaneStore
    {
        private readonly Lock _lock = new();
        private readonly SortedDictionary<(short, long, long), LaneTask> _tasks = [];
        private long _epoch;

        public ValueTask<Epoch> AcquireAsync(LaneKey lane, CancellationToken ct) => ValueTask.FromResult(new Epoch(++_epoch));

        public ValueTask<bool> AppendAsync(LaneKey lane, Epoch epoch, IReadOnlyList<LaneTask> tasks, CancellationToken ct)
        {
            lock (_lock)
            {
                foreach (var t in tasks)
                {
                    _tasks[(t.Subqueue, t.Pass, t.TaskNo)] = t;
                }
            }
            return ValueTask.FromResult(true);
        }

        public ValueTask<IReadOnlyList<LaneTask>> ReadAsync(LaneKey lane, short subqueue, LaneCursor after, int limit, CancellationToken ct)
        {
            lock (_lock)
            {
                IReadOnlyList<LaneTask> page = [.. _tasks.Values.Where(t => t.Subqueue > subqueue || t.Subqueue == subqueue && t.Cursor > after).Take(limit)];
                return ValueTask.FromResult(page);
            }
        }

        public ValueTask<bool> CompleteAsync(LaneKey lane, Epoch epoch, IReadOnlyCollection<LaneTaskId> taskNos, CancellationToken ct)
        {
            lock (_lock)
            {
                foreach (var t in taskNos)
                {
                    _tasks.Remove((t.Subqueue, t.Pass, t.TaskNo));
                }
            }
            return ValueTask.FromResult(true);
        }

        public ValueTask<int> DeleteRealmAsync(RealmId realm, int limit, CancellationToken ct) => ValueTask.FromResult(0);
    }
}
