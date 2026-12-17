using System.Buffers;
using System.Text;

namespace Seyir.Core.Cells;

/// <summary>
/// Flow'u cell'e eşler. Allocation yapmaz: kısa anahtarlar stack'te, uzunlar havuzdan
/// alınan buffer'da UTF-8'e çevrilir ve FNV-1a (64 bit) ile hash'lenir.
/// Cell sayısı küme kurulurken sabitlenir; hash fonksiyonu sürüm boyunca değişmez.
/// </summary>
public sealed class CellRouter
{
    private const int StackLimit = 256;
    private readonly int _cellCount;

    public CellRouter(int cellCount)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(cellCount, 1);
        _cellCount = cellCount;
    }

    public int CellCount => _cellCount;

    public CellId Route(RealmId realm, ReadOnlySpan<char> flowId)
    {
        Span<byte> realmBytes = stackalloc byte[16];
        realm.Value.TryWriteBytes(realmBytes);

        ulong hash = Fnv1a.Offset;
        hash = Fnv1a.Append(hash, realmBytes);
        hash = Fnv1a.Append(hash, (byte)'/');

        int max = Encoding.UTF8.GetMaxByteCount(flowId.Length);
        byte[]? rented = null;
        Span<byte> buffer = max <= StackLimit
            ? stackalloc byte[StackLimit]
            : (rented = ArrayPool<byte>.Shared.Rent(max));
        try
        {
            int written = Encoding.UTF8.GetBytes(flowId, buffer);
            hash = Fnv1a.Append(hash, buffer[..written]);
        }
        finally
        {
            if (rented is not null)
            {
                ArrayPool<byte>.Shared.Return(rented);
            }
        }

        return new CellId((int)(hash % (ulong)_cellCount) + 1);
    }

    // ReSharper disable once InconsistentNaming // algoritmanın adı FNV-1a
    private static class Fnv1a
    {
        public const ulong Offset = 14695981039346656037UL;
        private const ulong Prime = 1099511628211UL;

        public static ulong Append(ulong hash, ReadOnlySpan<byte> data)
        {
            foreach (byte b in data)
            {
                hash = (hash ^ b) * Prime;
            }
            return hash;
        }

        public static ulong Append(ulong hash, byte b) => (hash ^ b) * Prime;
    }
}
