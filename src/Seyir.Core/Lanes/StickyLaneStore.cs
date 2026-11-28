using Seyir.Core.Ports;

namespace Seyir.Core.Lanes;

/// <summary>
/// Sticky lane'lerin bellekteki backlog'u (kalıcı değil). Düğüm kapanırsa ya da lane başka düğüme geçerse içindeki işler
/// kaybolur; her sticky turn'ün ScheduleToStart alarmı (flow'un kaydında, kalıcı) onu normal kuyruğa geçirir. Böylece
/// her worker sürecinin kendine özel kuyruk adı veritabanında satır bırakmaz.
/// </summary>
public sealed class StickyLaneStore : ILaneStore
{
    private readonly Lock _lock = new();
    private readonly Dictionary<LaneKey, (long Epoch, SortedList<long, LaneTask> Tasks)> _lanes = [];

    public ValueTask<Epoch> AcquireAsync(LaneKey lane, CancellationToken ct)
    {
        lock (_lock)
        {
            var entry = _lanes.TryGetValue(lane, out var e) ? e : (0, new SortedList<long, LaneTask>());
            entry.Epoch++;
            _lanes[lane] = entry;
            return ValueTask.FromResult(new Epoch(entry.Epoch));
        }
    }

    public ValueTask<bool> AppendAsync(LaneKey lane, Epoch epoch, IReadOnlyList<LaneTask> tasks, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(tasks);
        lock (_lock)
        {
            if (!_lanes.TryGetValue(lane, out var e) || e.Epoch != epoch.Value)
            {
                return ValueTask.FromResult(false);
            }
            foreach (var t in tasks)
            {
                e.Tasks[t.TaskNo] = t;
            }
            return ValueTask.FromResult(true);
        }
    }

    public ValueTask<IReadOnlyList<LaneTask>> ReadAsync(LaneKey lane, long afterTaskNo, int limit, CancellationToken ct)
    {
        lock (_lock)
        {
            IReadOnlyList<LaneTask> result = _lanes.TryGetValue(lane, out var e)
                ? [.. e.Tasks.Values.Where(t => t.TaskNo > afterTaskNo).Take(limit)]
                : [];
            return ValueTask.FromResult(result);
        }
    }

    public ValueTask<bool> CompleteAsync(LaneKey lane, Epoch epoch, long taskNo, CancellationToken ct)
    {
        lock (_lock)
        {
            if (!_lanes.TryGetValue(lane, out var e) || e.Epoch != epoch.Value)
            {
                return ValueTask.FromResult(false);
            }
            e.Tasks.Remove(taskNo);
            return ValueTask.FromResult(true);
        }
    }

    /// <summary>Lane kaldırıldı: backlog'u silinir ve döner (çağıran normal kuyruğa aktarır).</summary>
    public IReadOnlyList<LaneTask> Forget(LaneKey lane)
    {
        lock (_lock)
        {
            return _lanes.Remove(lane, out var e) ? [.. e.Tasks.Values] : [];
        }
    }

    /// <summary>Gözlem: bellekteki sticky lane sayısı.</summary>
    public int Count
    {
        get
        {
            lock (_lock)
            {
                return _lanes.Count;
            }
        }
    }
}
