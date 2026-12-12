using Seyir.Core.Ports;

namespace Seyir.Testing;

/// <summary>Testlerde lane store'unun bütün işlerine bakmak için.</summary>
public static class LaneStoreTesting
{
    /// <summary>Lane'in işleri, subqueue sırasıyla, en çok <paramref name="limit"/> tane.</summary>
    public static async ValueTask<IReadOnlyList<LaneTask>> ReadAllAsync(this ILaneStore store, LaneKey lane, int limit, CancellationToken ct)
    {
        var all = new List<LaneTask>();
        for (short subqueue = 1; subqueue <= LaneSubqueues.Levels && all.Count < limit; subqueue++)
        {
            all.AddRange(await store.ReadAsync(lane, subqueue, LaneCursor.Start, limit - all.Count, ct));
        }
        return all;
    }
}
