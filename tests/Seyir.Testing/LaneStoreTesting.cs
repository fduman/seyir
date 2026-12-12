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
}
