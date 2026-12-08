using Seyir.Core;
using Seyir.Core.Ports;

namespace Seyir.MemoryStore;

public sealed class InMemoryLaneStore : ILaneStore
{
    private readonly Lock _gate = new();
    private readonly Dictionary<LaneKey, LaneState> _lanes = new();

    public ValueTask<Epoch> AcquireAsync(LaneKey lane, CancellationToken ct)
    {
        lock (_gate)
        {
            ct.ThrowIfCancellationRequested();
            if (!_lanes.TryGetValue(lane, out var state))
            {
                state = new LaneState();
                _lanes.Add(lane, state);
            }
            state.Epoch = state.Epoch is { } epoch ? epoch.Next() : new Epoch(1);
            return ValueTask.FromResult(state.Epoch.Value);
        }
    }

    public ValueTask<bool> AppendAsync(LaneKey lane, Epoch epoch, IReadOnlyList<LaneTask> tasks, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(tasks);
        lock (_gate)
        {
            ct.ThrowIfCancellationRequested();
            if (!_lanes.TryGetValue(lane, out var state) || state.Epoch != epoch)
            {
                return ValueTask.FromResult(false);
            }

            var additions = new SortedSet<LaneTask>(TaskComparer.Instance);
            foreach (var task in tasks)
            {
                ct.ThrowIfCancellationRequested();
                if (!state.Tasks.Contains(task) && !additions.Contains(task))
                {
                    additions.Add(Copy(task));
                }
            }
            ct.ThrowIfCancellationRequested();
            foreach (var task in additions)
            {
                state.Tasks.Add(task);
            }
            return ValueTask.FromResult(true);
        }
    }

    public ValueTask<IReadOnlyList<LaneTask>> ReadAsync(LaneKey lane, long afterTaskNo, int limit, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        lock (_gate)
        {
            ct.ThrowIfCancellationRequested();
            var result = new List<LaneTask>();
            if (afterTaskNo != long.MaxValue && _lanes.TryGetValue(lane, out var state))
            {
                var lower = new LaneTask(afterTaskNo + 1, default);
                var upper = new LaneTask(long.MaxValue, default);
                foreach (var task in state.Tasks.GetViewBetween(lower, upper))
                {
                    ct.ThrowIfCancellationRequested();
                    result.Add(Copy(task));
                    if (result.Count == limit)
                    {
                        break;
                    }
                }
            }
            ct.ThrowIfCancellationRequested();
            return ValueTask.FromResult<IReadOnlyList<LaneTask>>(result);
        }
    }

    public ValueTask<long> CountAsync(LaneKey lane, long limit, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        lock (_gate)
        {
            ct.ThrowIfCancellationRequested();
            return ValueTask.FromResult(_lanes.TryGetValue(lane, out var state) ? Math.Min((long)state.Tasks.Count, limit) : 0);
        }
    }

    public ValueTask<bool> CompleteAsync(LaneKey lane, Epoch epoch, IReadOnlyCollection<long> taskNos, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(taskNos);
        lock (_gate)
        {
            ct.ThrowIfCancellationRequested();
            if (!_lanes.TryGetValue(lane, out var state) || state.Epoch != epoch)
            {
                return ValueTask.FromResult(false);
            }

            var removals = new List<long>();
            foreach (var taskNo in taskNos)
            {
                ct.ThrowIfCancellationRequested();
                removals.Add(taskNo);
            }
            ct.ThrowIfCancellationRequested();
            foreach (var taskNo in removals)
            {
                state.Tasks.Remove(new LaneTask(taskNo, default));
            }
            return ValueTask.FromResult(true);
        }
    }

    public ValueTask<int> DeleteRealmAsync(RealmId realm, int limit, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        lock (_gate)
        {
            ct.ThrowIfCancellationRequested();
            var lanes = new List<KeyValuePair<LaneKey, LaneState>>();
            var removals = new List<(LaneState State, LaneTask Task)>();
            foreach (var entry in _lanes)
            {
                ct.ThrowIfCancellationRequested();
                if (entry.Key.Realm != realm)
                {
                    continue;
                }
                lanes.Add(entry);
                if (removals.Count < limit)
                {
                    foreach (var task in entry.Value.Tasks)
                    {
                        ct.ThrowIfCancellationRequested();
                        removals.Add((entry.Value, task));
                        if (removals.Count == limit)
                        {
                            break;
                        }
                    }
                }
            }
            ct.ThrowIfCancellationRequested();
            foreach (var entry in lanes)
            {
                entry.Value.Epoch = null;
            }
            foreach (var (state, task) in removals)
            {
                state.Tasks.Remove(task);
            }
            foreach (var entry in lanes)
            {
                if (entry.Value.Tasks.Count == 0)
                {
                    _lanes.Remove(entry.Key);
                }
            }
            return ValueTask.FromResult(removals.Count);
        }
    }

    private static LaneTask Copy(LaneTask task) =>
        new(task.TaskNo, new Blob(task.Payload.Data.ToArray(), task.Payload.Format));

    private sealed class LaneState
    {
        public Epoch? Epoch { get; set; }
        public SortedSet<LaneTask> Tasks { get; } = new(TaskComparer.Instance);
    }

    private sealed class TaskComparer : IComparer<LaneTask>
    {
        public static TaskComparer Instance { get; } = new();

        public int Compare(LaneTask x, LaneTask y) => x.TaskNo.CompareTo(y.TaskNo);
    }
}