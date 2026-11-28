using Seyir.Core.Ports;
using Seyir.Core.Queues;
using Seyir.Protocol.Persistence;

namespace Seyir.Core.Lanes;

/// <summary>
/// Düğümdeki lane'ler (Temporal: matching engine). Lane ilk kullanımda oluşturulur; sahipliği başka düğüme geçen
/// lane <see cref="Remove"/> ile kapatılır (bekleyen poller'lar boş döner, yeniden poll yeni sahibe yönlenir).
/// </summary>
public sealed class LaneRegistry(ILaneStore store, ITaskStarter starter, LaneOptions? options = null) : IDisposable
{
    private readonly Dictionary<LaneKey, Lane> _lanes = [];
    private readonly Lock _lock = new();
    private bool _closed;

    public Lane Get(LaneKey key)
    {
        lock (_lock)
        {
            if (_closed)
            {
                // Düğüm kapanıyor: kapalı bir lane (poll hemen boş döner, teklif LaneUnavailableException ile reddedilir).
                var closed = new Lane(key, store, starter, options);
                closed.Dispose();
                return closed;
            }
            if (!_lanes.TryGetValue(key, out var lane))
            {
                lane = new Lane(key, store, starter, options);
                _lanes[key] = lane;
            }
            return lane;
        }
    }

    /// <summary>Açık lane (yoksa null; yenisi açılmaz). Query cevabı gibi yalnızca var olan lane'i ilgilendiren işler için.</summary>
    public Lane? TryGet(LaneKey key)
    {
        lock (_lock)
        {
            return _lanes.GetValueOrDefault(key);
        }
    }

    /// <summary>Lane'i kapatıp çıkarır; yeniden istenirse store'dan baştan yüklenir.</summary>
    public void Remove(LaneKey key)
    {
        Lane? removed;
        lock (_lock)
        {
            _lanes.Remove(key, out removed);
        }
        removed?.Dispose();
    }

    /// <summary>
    /// Bütün lane'leri kapatır ve yenilerinin açılmasını engeller (düğüm kapanışı): bekleyen poll'lar boş döner,
    /// sonrakiler beklemez.
    /// </summary>
    public void Close()
    {
        List<Lane> closing;
        lock (_lock)
        {
            _closed = true;
            closing = [.. _lanes.Values];
            _lanes.Clear();
        }
        foreach (var lane in closing)
        {
            lane.Dispose();
        }
    }

    /// <summary>Gözlem için anlık liste.</summary>
    public IReadOnlyList<Lane> Snapshot()
    {
        lock (_lock)
        {
            return [.. _lanes.Values];
        }
    }

    public void Dispose()
    {
        lock (_lock)
        {
            foreach (var lane in _lanes.Values)
            {
                lane.Dispose();
            }
            _lanes.Clear();
        }
    }

    /// <summary>Dispatch kaydının lane'i, bölümü burada seçilerek: turn ise workflow lane'i, step ise activity lane'i.</summary>
    public static LaneKey KeyOf(DispatchRecord record) => KeyOf(record, LanePartitions.Pick());

    /// <summary>Dispatch kaydının verilen bölümdeki lane'i.</summary>
    public static LaneKey KeyOf(DispatchRecord record, int partition)
    {
        ArgumentNullException.ThrowIfNull(record);
        var realm = new RealmId(Guid.ParseExact(record.RealmId, "N"));
        return record.WorkCase switch
        {
            DispatchRecord.WorkOneofCase.Turn => LanePartitions.KeyOf(realm, record.TaskQueue, LaneKind.Turn, partition),
            DispatchRecord.WorkOneofCase.Step => LanePartitions.KeyOf(realm, record.TaskQueue, LaneKind.Step, partition),
            _ => throw new ArgumentException($"Dispatch record has no work: {record.WorkCase}.", nameof(record)),
        };
    }
}

/// <summary>Dispatch işleyicisinin çıkışı: işi lane'ine teslim eder.</summary>
public sealed class LaneDispatchSink(LaneRegistry lanes) : IDispatchSink
{
    public ValueTask DispatchAsync(DispatchRecord record, CancellationToken ct) => lanes.Get(LaneRegistry.KeyOf(record)).OfferAsync(record, ct);
}
