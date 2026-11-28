using System.Collections.Frozen;
using System.IO.Hashing;
using System.Text;
using Seyir.Core;

namespace Seyir.Cluster.Membership;

/// <summary>
/// Kümede canlı bir düğüm (veritabanındaki heartbeat tablosundan okunur). <see cref="SessionId"/> düğümün
/// başlatılışını ayırır: aynı adla yeniden başlayan düğüm de üyelik değişikliği sayılır. Halkadaki yeri yalnızca
/// <see cref="NodeId"/>'ye bağlıdır.
/// </summary>
public readonly record struct ClusterMember(string NodeId, string Address, Guid SessionId = default);

/// <summary>
/// Cell'leri düğümlere dağıtan consistent hashing halkası. Her düğüm halkaya birçok sanal noktayla girer;
/// düğüm eklenip çıktığında yalnızca o düğümün komşu aralıklarındaki cell'ler yer değiştirir.
/// Değişmez (immutable): üyelik değişince yeni halka kurulur, okuyucular kilitsiz çalışır.
/// Sahiplik tavsiyedir; doğruluk veritabanındaki epoch fence'tedir.
/// </summary>
public sealed class CellRing
{
    private const int VirtualNodesPerMember = 128;

    private readonly ulong[] _points;
    private readonly ClusterMember[] _owners;

    public CellRing(IEnumerable<ClusterMember> members)
    {
        ArgumentNullException.ThrowIfNull(members);
        var entries = new List<(ulong Point, ClusterMember Member)>();
        foreach (var member in members.DistinctBy(m => m.NodeId))
        {
            for (int v = 0; v < VirtualNodesPerMember; v++)
            {
                entries.Add((Hash($"{member.NodeId}#{v}"), member));
            }
        }
        entries.Sort((a, b) => a.Point.CompareTo(b.Point));
        _points = entries.Select(e => e.Point).ToArray();
        _owners = entries.Select(e => e.Member).ToArray();
        Members = entries.Select(e => e.Member).DistinctBy(m => m.NodeId).ToFrozenSet();
    }

    public FrozenSet<ClusterMember> Members { get; }

    /// <summary>Cell'in sahibi olması gereken düğüm. Küme boşsa null.</summary>
    public ClusterMember? OwnerOf(CellId cell)
    {
        if (_points.Length == 0)
        {
            return null;
        }
        Span<byte> key = stackalloc byte[4];
        BitConverter.TryWriteBytes(key, cell.Value);
        ulong h = XxHash64.HashToUInt64(key);
        int i = Array.BinarySearch(_points, h);
        if (i < 0)
        {
            i = ~i;
        }
        return _owners[i == _points.Length ? 0 : i];
    }

    private static ulong Hash(string s) => XxHash64.HashToUInt64(Encoding.UTF8.GetBytes(s));
}
