using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Frozen;
using System.IO.Hashing;
using System.Text;
using Seyir.Core;
using Seyir.Core.Ports;

namespace Seyir.Cluster.Membership;

/// <summary>
/// Kümede canlı bir düğüm (veritabanındaki heartbeat tablosundan okunur). <see cref="SessionId"/> düğümün
/// başlatılışını ayırır: aynı adla yeniden başlayan düğüm de üyelik değişikliği sayılır. Halkadaki yeri yalnızca
/// <see cref="NodeId"/>'ye bağlıdır.
/// </summary>
public readonly record struct ClusterMember(string NodeId, string Address, Guid SessionId = default);

/// <summary>
/// Cell'leri ve lane'leri düğümlere dağıtan consistent hashing halkası. Her düğüm halkaya birçok sanal noktayla girer;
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
        // Halka düğümler arası bir sözleşme: bayt sırası işlemciden bağımsız (little-endian) sabittir.
        Span<byte> key = stackalloc byte[4];
        BinaryPrimitives.WriteInt32LittleEndian(key, cell.Value);
        return OwnerOfPoint(XxHash64.HashToUInt64(key));
    }

    /// <summary>
    /// Lane'in (task queue bölümünün) sahibi olması gereken düğüm (Temporal: matching halkası). Lane'ler cell'lerden
    /// bağımsız dağılır: anahtar uzayları ayrıdır. Küme boşsa null.
    /// </summary>
    public ClusterMember? OwnerOf(LaneKey lane)
    {
        if (_points.Length == 0)
        {
            return null;
        }
        // 'L' | realm (16) | tür (1) | ad (UTF-8)
        int length = 18 + Encoding.UTF8.GetByteCount(lane.Name);
        byte[]? rented = null;
        Span<byte> key = length <= 256 ? stackalloc byte[256] : (rented = ArrayPool<byte>.Shared.Rent(length));
        try
        {
            key[0] = (byte)'L';
            lane.Realm.Value.TryWriteBytes(key[1..17]);
            key[17] = (byte)lane.Kind;
            Encoding.UTF8.GetBytes(lane.Name, key[18..]);
            return OwnerOfPoint(XxHash64.HashToUInt64(key[..length]));
        }
        finally
        {
            if (rented is not null)
            {
                ArrayPool<byte>.Shared.Return(rented);
            }
        }
    }

    private ClusterMember? OwnerOfPoint(ulong h)
    {
        if (_points.Length == 0)
        {
            return null;
        }
        int i = Array.BinarySearch(_points, h);
        if (i < 0)
        {
            i = ~i;
        }
        return _owners[i == _points.Length ? 0 : i];
    }

    private static ulong Hash(string s) => XxHash64.HashToUInt64(Encoding.UTF8.GetBytes(s));
}
