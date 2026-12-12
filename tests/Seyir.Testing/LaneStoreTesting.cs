using Seyir.Core.Lanes;
using Seyir.Core.Ports;

namespace Seyir.Testing;

/// <summary>Testlerde lane store'unun bütün işlerine bakmak için.</summary>
public static class LaneStoreTesting
{
    /// <summary>Lane'in işleri, subqueue sırasıyla, en çok <paramref name="limit"/> tane.</summary>
    public static ValueTask<IReadOnlyList<LaneTask>> ReadAllAsync(this ILaneStore store, LaneKey lane, int limit, CancellationToken ct)
    {
        return store.ReadAsync(lane, 1, LaneCursor.Start, limit, ct);
    }

    /// <summary>Store'daki backlog'un hepsi varsayılan seviyedeymiş gibi lane'in gözlemi.</summary>
    public static LaneDescription Describe(this Lane lane, long backlogCount)
    {
        ArgumentNullException.ThrowIfNull(lane);
        return lane.Describe(new Dictionary<short, long> { [LaneSubqueues.Default] = backlogCount });
    }
}
