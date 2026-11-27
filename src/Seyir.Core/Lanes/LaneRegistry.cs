using Seyir.Core.Ports;
using Seyir.Core.Queues;
using Seyir.Protocol.Persistence;

namespace Seyir.Core.Lanes;

/// <summary>
/// Düğümdeki lane'ler (Temporal: matching engine). Lane ilk kullanımda oluşturulur. Faz 1: tek düğüm, her task
/// queue tek bölüm; bölümleme ve lane sahipliğinin dağıtılması Faz 2.
/// </summary>
public sealed class LaneRegistry(ILaneStore store, ITaskStarter starter, LaneOptions? options = null) : IDisposable
{
    private readonly Dictionary<LaneKey, Lane> _lanes = [];
    private readonly Lock _lock = new();

    public Lane Get(LaneKey key)
    {
        lock (_lock)
        {
            if (!_lanes.TryGetValue(key, out var lane))
            {
                lane = new Lane(key, store, starter, options);
                _lanes[key] = lane;
            }
            return lane;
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

    /// <summary>Dispatch kaydının lane'i: turn ise workflow lane'i, step ise activity lane'i.</summary>
    public static LaneKey KeyOf(DispatchRecord record)
    {
        ArgumentNullException.ThrowIfNull(record);
        var realm = new RealmId(Guid.ParseExact(record.RealmId, "N"));
        return record.WorkCase switch
        {
            DispatchRecord.WorkOneofCase.Turn => new LaneKey(realm, record.TaskQueue, LaneKind.Turn),
            DispatchRecord.WorkOneofCase.Step => new LaneKey(realm, record.TaskQueue, LaneKind.Step),
            _ => throw new ArgumentException($"Dispatch record has no work: {record.WorkCase}.", nameof(record)),
        };
    }
}

/// <summary>Dispatch işleyicisinin çıkışı: işi lane'ine teslim eder.</summary>
public sealed class LaneDispatchSink(LaneRegistry lanes) : IDispatchSink
{
    public ValueTask DispatchAsync(DispatchRecord record, CancellationToken ct) => lanes.Get(LaneRegistry.KeyOf(record)).OfferAsync(record, ct);
}
