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

    // Epoch'lar bütün store'da artar ve hiç yeniden kullanılmaz: Forget'tan sonra açılan lane'in iş numaraları
    // (epoch << 32 + sıra) eski lane örneğininkilerle çakışmaz, eski örneğin geç kalan yazısı ve silmesi reddedilir.
    private long _lastEpoch;

    public ValueTask<Epoch> AcquireAsync(LaneKey lane, CancellationToken ct)
    {
        lock (_lock)
        {
            var tasks = _lanes.TryGetValue(lane, out var e) ? e.Tasks : new SortedList<long, LaneTask>();
            long epoch = ++_lastEpoch;
            _lanes[lane] = (epoch, tasks);
            return ValueTask.FromResult(new Epoch(epoch));
        }
    }

    public ValueTask<long> CountAsync(LaneKey lane, long limit, CancellationToken ct)
    {
        lock (_lock)
        {
            return ValueTask.FromResult(_lanes.TryGetValue(lane, out var e) ? Math.Min(e.Tasks.Count, limit) : 0L);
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

    public ValueTask<bool> CompleteAsync(LaneKey lane, Epoch epoch, IReadOnlyCollection<long> taskNos, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(taskNos);
        lock (_lock)
        {
            if (!_lanes.TryGetValue(lane, out var e) || e.Epoch != epoch.Value)
            {
                return ValueTask.FromResult(false);
            }
            foreach (long taskNo in taskNos)
            {
                e.Tasks.Remove(taskNo);
            }
            return ValueTask.FromResult(true);
        }
    }

    public ValueTask<int> DeleteRealmAsync(RealmId realm, int limit, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        int deleted = 0;
        lock (_lock)
        {
            foreach (var key in _lanes.Keys.Where(k => k.Realm == realm).ToList())
            {
                deleted += _lanes[key].Tasks.Count;
                _lanes.Remove(key);
            }
        }
        // Bellekte hepsi bir kerede silinir: sınırdan az döner ki çağıran döngü bitsin.
        return ValueTask.FromResult(Math.Min(deleted, limit - 1));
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
