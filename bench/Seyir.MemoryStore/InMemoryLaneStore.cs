using System.Collections.Concurrent;
using Seyir.Core;
using Seyir.Core.Ports;

namespace Seyir.MemoryStore;

/// <summary>
/// Yük testleri için geçici lane deposu. Her lane'in kendi kilidi vardır; farklı lane'ler birbirini beklemez.
/// <see cref="DeleteRealmAsync"/> boşalan lane'i sözlükten çıkarırken onu <see cref="LaneState.Removed"/> diye işaretler;
/// o lane'i daha önce okumuş bir işlem kilidi alınca bunu görür ve lane'i sözlükten yeniden arar.
/// </summary>
public sealed class InMemoryLaneStore : ILaneStore
{
    private readonly ConcurrentDictionary<LaneKey, LaneState> _lanes = new();
    private readonly Lock _deleteGate = new();

    public ValueTask<Epoch> AcquireAsync(LaneKey lane, CancellationToken ct)
    {
        while (true)
        {
            var state = _lanes.GetOrAdd(lane, static _ => new LaneState());
            lock (state)
            {
                ct.ThrowIfCancellationRequested();
                if (state.Removed)
                {
                    continue;
                }
                state.Epoch = state.Epoch is { } epoch ? epoch.Next() : new Epoch(1);
                return ValueTask.FromResult(state.Epoch.Value);
            }
        }
    }

    public ValueTask<bool> AppendAsync(LaneKey lane, Epoch epoch, IReadOnlyList<LaneTask> tasks, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(tasks);
        while (true)
        {
            if (!_lanes.TryGetValue(lane, out var state))
            {
                ct.ThrowIfCancellationRequested();
                return ValueTask.FromResult(false);
            }
            lock (state)
            {
                ct.ThrowIfCancellationRequested();
                if (state.Removed)
                {
                    continue;
                }
                if (state.Epoch != epoch)
                {
                    return ValueTask.FromResult(false);
                }
                return ValueTask.FromResult(Append(state, tasks, ct));
            }
        }
    }

    private static bool Append(LaneState state, IReadOnlyList<LaneTask> tasks, CancellationToken ct)
    {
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
        return true;
    }

    public ValueTask<IReadOnlyList<LaneTask>> ReadAsync(LaneKey lane, short subqueue, LaneCursor after, int limit, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        while (true)
        {
            if (!_lanes.TryGetValue(lane, out var state))
            {
                ct.ThrowIfCancellationRequested();
                return ValueTask.FromResult<IReadOnlyList<LaneTask>>([]);
            }
            lock (state)
            {
                ct.ThrowIfCancellationRequested();
                if (!state.Removed)
                {
                    return ValueTask.FromResult<IReadOnlyList<LaneTask>>(Read(state, subqueue, after, limit, ct));
                }
            }
        }
    }

    private static List<LaneTask> Read(LaneState state, short subqueue, LaneCursor after, int limit, CancellationToken ct)
    {
        var result = new List<LaneTask>();
        var lower = new LaneTask(after.TaskNo, default, subqueue, after.Pass);
        var upper = new LaneTask(long.MaxValue, default, short.MaxValue, long.MaxValue);
        foreach (var task in state.Tasks.GetViewBetween(lower, upper))
        {
            ct.ThrowIfCancellationRequested();
            if (task.Subqueue == subqueue && task.Cursor <= after)
            {
                continue;
            }
            result.Add(Copy(task));
            if (result.Count == limit)
            {
                break;
            }
        }
        ct.ThrowIfCancellationRequested();
        return result;
    }

    public ValueTask<long> CountAsync(LaneKey lane, long limit, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        while (true)
        {
            if (!_lanes.TryGetValue(lane, out var state))
            {
                ct.ThrowIfCancellationRequested();
                return ValueTask.FromResult(0L);
            }
            lock (state)
            {
                ct.ThrowIfCancellationRequested();
                if (!state.Removed)
                {
                    return ValueTask.FromResult(Math.Min(state.Tasks.Count, limit));
                }
            }
        }
    }

    public ValueTask<bool> CompleteAsync(LaneKey lane, Epoch epoch, IReadOnlyCollection<LaneTaskId> tasks, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(tasks);
        while (true)
        {
            if (!_lanes.TryGetValue(lane, out var state))
            {
                ct.ThrowIfCancellationRequested();
                return ValueTask.FromResult(false);
            }
            lock (state)
            {
                ct.ThrowIfCancellationRequested();
                if (state.Removed)
                {
                    continue;
                }
                if (state.Epoch != epoch)
                {
                    return ValueTask.FromResult(false);
                }
                Complete(state, tasks, ct);
                return ValueTask.FromResult(true);
            }
        }
    }

    private static void Complete(LaneState state, IReadOnlyCollection<LaneTaskId> tasks, CancellationToken ct)
    {
        var removals = new List<LaneTaskId>();
        foreach (var taskNo in tasks)
        {
            ct.ThrowIfCancellationRequested();
            removals.Add(taskNo);
        }
        ct.ThrowIfCancellationRequested();
        foreach (var taskNo in removals)
        {
            state.Tasks.Remove(new LaneTask(taskNo.TaskNo, default, taskNo.Subqueue, taskNo.Pass));
        }
    }

    public ValueTask<int> DeleteRealmAsync(RealmId realm, int limit, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        // Birden çok lane kilidini yalnızca bu metot tutar; aynı anda tek silme çalışsın diye _deleteGate alınır,
        // böylece kilitler hangi sırayla alınırsa alınsın kilitlenme olmaz.
        lock (_deleteGate)
        {
            var lanes = _lanes.Where(entry => entry.Key.Realm == realm).ToArray();
            var held = new List<LaneState>(lanes.Length);
            try
            {
                foreach (var entry in lanes)
                {
                    Monitor.Enter(entry.Value);
                    held.Add(entry.Value);
                }
                ct.ThrowIfCancellationRequested();
                var removals = new List<(LaneState State, LaneTask Task)>();
                foreach (var entry in lanes)
                {
                    ct.ThrowIfCancellationRequested();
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
                        entry.Value.Removed = true;
                        _lanes.TryRemove(entry);
                    }
                }
                return ValueTask.FromResult(removals.Count);
            }
            finally
            {
                foreach (var state in held)
                {
                    Monitor.Exit(state);
                }
            }
        }
    }

    private static LaneTask Copy(LaneTask task) =>
        task with { Payload = new Blob(task.Payload.Data.ToArray(), task.Payload.Format) };

    private sealed class LaneState
    {
        public Epoch? Epoch { get; set; }
        public bool Removed { get; set; }
        public SortedSet<LaneTask> Tasks { get; } = new(TaskComparer.Instance);
    }

    private sealed class TaskComparer : IComparer<LaneTask>
    {
        public static TaskComparer Instance { get; } = new();

        public int Compare(LaneTask x, LaneTask y)
        {
            int c = x.Subqueue.CompareTo(y.Subqueue);
            return c != 0 ? c : x.Cursor.CompareTo(y.Cursor);
        }
    }
}