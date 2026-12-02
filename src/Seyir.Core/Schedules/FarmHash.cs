using System.Buffers.Binary;
using System.Numerics;

namespace Seyir.Core.Schedules;

/// <summary>
/// FarmHash Fingerprint32 (github.com/dgryski/go-farm, MIT; farmhashmk). Yalnızca schedule jitter'ı için: Temporal
/// jitter'ı bununla hesaplar, aynı schedule Seyir'de de aynı anlarda çalışsın diye birebir taşındı.
/// </summary>
internal static class FarmHash
{
    private const uint C1 = 0xcc9e2d51;
    private const uint C2 = 0x1b873593;

    private static uint Fmix(uint h)
    {
        h ^= h >> 16;
        h *= 0x85ebca6b;
        h ^= h >> 13;
        h *= 0xc2b2ae35;
        h ^= h >> 16;
        return h;
    }

    private static uint Mur(uint a, uint h)
    {
        a *= C1;
        a = BitOperations.RotateRight(a, 17);
        a *= C2;
        h ^= a;
        h = BitOperations.RotateRight(h, 19);
        return h * 5 + 0xe6546b64;
    }

    private static uint U32(ReadOnlySpan<byte> s, int at) => BinaryPrimitives.ReadUInt32LittleEndian(s[at..]);

    private static uint Len0To4(ReadOnlySpan<byte> s, uint seed)
    {
        uint b = seed, c = 9;
        foreach (byte x in s)
        {
            b = b * C1 + (uint)(sbyte)x;
            c ^= b;
        }
        return Fmix(Mur(b, Mur((uint)s.Length, c)));
    }

    private static uint Len5To12(ReadOnlySpan<byte> s, uint seed)
    {
        int len = s.Length;
        uint a = (uint)len, b = (uint)(len * 5), c = 9, d = b + seed;
        a += U32(s, 0);
        b += U32(s, len - 4);
        c += U32(s, (len >> 1) & 4);
        return Fmix(seed ^ Mur(c, Mur(b, Mur(a, d))));
    }

    private static uint Len13To24(ReadOnlySpan<byte> s, uint seed)
    {
        int len = s.Length;
        uint a = U32(s, (len >> 1) - 4);
        uint b = U32(s, 4);
        uint c = U32(s, len - 8);
        uint d = U32(s, len >> 1);
        uint e = U32(s, 0);
        uint f = U32(s, len - 4);
        uint h = d * C1 + (uint)len + seed;
        a = BitOperations.RotateRight(a, 12) + f;
        h = Mur(c, h) + a;
        a = BitOperations.RotateRight(a, 3) + c;
        h = Mur(e, h) + a;
        a = BitOperations.RotateRight(a + f, 12) + d;
        h = Mur(b ^ seed, h) + a;
        return Fmix(h);
    }

    public static uint Fingerprint32(ReadOnlySpan<byte> s)
    {
        int len = s.Length;
        if (len <= 24)
        {
            return len <= 12 ? (len <= 4 ? Len0To4(s, 0) : Len5To12(s, 0)) : Len13To24(s, 0);
        }
        uint h = (uint)len, g = C1 * (uint)len, f = g;
        uint a0 = BitOperations.RotateRight(U32(s, len - 4) * C1, 17) * C2;
        uint a1 = BitOperations.RotateRight(U32(s, len - 8) * C1, 17) * C2;
        uint a2 = BitOperations.RotateRight(U32(s, len - 16) * C1, 17) * C2;
        uint a3 = BitOperations.RotateRight(U32(s, len - 12) * C1, 17) * C2;
        uint a4 = BitOperations.RotateRight(U32(s, len - 20) * C1, 17) * C2;
        h ^= a0;
        h = BitOperations.RotateRight(h, 19);
        h = h * 5 + 0xe6546b64;
        h ^= a2;
        h = BitOperations.RotateRight(h, 19);
        h = h * 5 + 0xe6546b64;
        g ^= a1;
        g = BitOperations.RotateRight(g, 19);
        g = g * 5 + 0xe6546b64;
        g ^= a3;
        g = BitOperations.RotateRight(g, 19);
        g = g * 5 + 0xe6546b64;
        f += a4;
        f = BitOperations.RotateRight(f, 19) + 113;
        while (s.Length > 20)
        {
            uint a = U32(s, 0), b = U32(s, 4), c = U32(s, 8), d = U32(s, 12), e = U32(s, 16);
            h += a;
            g += b;
            f += c;
            h = Mur(d, h) + e;
            g = Mur(c, g) + a;
            f = Mur(b + e * C1, f) + d;
            f += g;
            g += f;
            s = s[20..];
        }
        g = BitOperations.RotateRight(g, 11) * C1;
        g = BitOperations.RotateRight(g, 17) * C1;
        f = BitOperations.RotateRight(f, 11) * C1;
        f = BitOperations.RotateRight(f, 17) * C1;
        h = BitOperations.RotateRight(h + g, 19);
        h = h * 5 + 0xe6546b64;
        h = BitOperations.RotateRight(h, 17) * C1;
        h = BitOperations.RotateRight(h + f, 19);
        h = h * 5 + 0xe6546b64;
        h = BitOperations.RotateRight(h, 17) * C1;
        return h;
    }
}
