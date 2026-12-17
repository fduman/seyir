using System.Runtime.InteropServices;

namespace Seyir.Core;

/// <summary>
/// Düğüm genelinde kümülatif iç sayaçlar: yük örnekleyicisi (küme analizi) her örnekte okur ve farkını alır. Bir düğümün bütün
/// cell'leri, flow motorları ve SQLite yazarı aynı örneği paylaşır (composition root verir); verilmezse her sahibin kendi
/// örneği vardır ve kimse okumaz.
/// </summary>
/// <remarks>
/// Sayaçlar işlemci başına şeritlidir (<see cref="Thread.GetCurrentProcessorId"/>; her şerit kendi cache satırlarında): çok
/// çekirdekte paralel cell'ler aynı satırı birbirinden çekmez. Yazma yalnızca kendi şeridine <see cref="Interlocked"/>;
/// okuma bütün şeritleri toplar (örnekleyici, 5 sn'de bir). Thread şerit değiştirse de toplam doğru kalır.
/// </remarks>
public sealed class NodeCounters
{
    /// <summary>Bu süreden uzun süren yazı bileti beklemesi "yavaş" sayılır.</summary>
    public static readonly TimeSpan SlowWriteWait = TimeSpan.FromMilliseconds(100);

    /// <summary>Bir şerit: dokuz sayaç (72 bayt) ve komşu şeritle aynı satırı (ve önceden getirilen komşu satırı) paylaşmamak için dolgu.</summary>
    [StructLayout(LayoutKind.Explicit, Size = 128)]
    private struct Stripe
    {
        [FieldOffset(0)] public long WriteWaits;
        [FieldOffset(8)] public long WriteWaitTicks;
        [FieldOffset(16)] public long SlowWriteWaits;
        [FieldOffset(24)] public long CacheHits;
        [FieldOffset(32)] public long CacheMisses;
        [FieldOffset(40)] public long CacheEvictions;
        [FieldOffset(48)] public long SqliteWrites;
        [FieldOffset(56)] public long SqliteWaitTicks;
        [FieldOffset(64)] public long CacheByteEvictions;
    }

    private readonly Stripe[] _stripes = new Stripe[(int)Math.Min(64, System.Numerics.BitOperations.RoundUpToPowerOf2((uint)Environment.ProcessorCount))];

    private ref Stripe Mine => ref _stripes[Thread.GetCurrentProcessorId() & (_stripes.Length - 1)];

    /// <summary>Cell kuyruğu okumaları, tür ve nedene göre (kalıcı metrik; kuyruk işleyicileri yazar).</summary>
    public Queues.QueueReadCounters QueueReads { get; } = new();

    /// <summary>İşlenen alarmlar, tür, sonuç ve flow'un kaynağına göre (kalıcı metrik; alarm işleyicisi yazar).</summary>
    public Queues.AlarmOutcomeCounters AlarmOutcomes { get; } = new();

    /// <summary>Bir cell yazısı bilet için (kapı, kira yenilemesi) bu kadar bekledi; beklemeden alınan biletler sayılmaz.</summary>
    public void WriteTicketWaited(TimeSpan wait)
    {
        ref var s = ref Mine;
        Interlocked.Increment(ref s.WriteWaits);
        Interlocked.Add(ref s.WriteWaitTicks, wait.Ticks);
        if (wait >= SlowWriteWait)
        {
            Interlocked.Increment(ref s.SlowWriteWaits);
        }
    }

    /// <summary>Flow motoru bir flow'u önbellekte buldu (<paramref name="hit"/>) ya da veritabanından yeniden kurdu.</summary>
    public void FlowCacheLookup(bool hit)
    {
        ref var s = ref Mine;
        Interlocked.Increment(ref hit ? ref s.CacheHits : ref s.CacheMisses);
    }

    /// <summary>Önbellek dolduğu için boştaki flow'lar atıldı; <paramref name="forBytes"/> tanesi sayı değil bayt sınırı için.</summary>
    public void FlowCacheEvicted(int count, int forBytes = 0)
    {
        if (count > 0)
        {
            Interlocked.Add(ref Mine.CacheEvictions, count);
        }
        if (forBytes > 0)
        {
            Interlocked.Add(ref Mine.CacheByteEvictions, forBytes);
        }
    }

    /// <summary>SQLite'ın tek yazar kapısında bu kadar beklendi.</summary>
    public void SqliteWriterWaited(TimeSpan wait)
    {
        ref var s = ref Mine;
        Interlocked.Increment(ref s.SqliteWrites);
        Interlocked.Add(ref s.SqliteWaitTicks, wait.Ticks);
    }

    public NodeCountersSnapshot Read()
    {
        long a = 0, b = 0, c = 0, d = 0, e = 0, f = 0, g = 0, h = 0, k = 0;
        for (int i = 0; i < _stripes.Length; i++)
        {
            ref var s = ref _stripes[i];
            a += Volatile.Read(ref s.WriteWaits);
            b += Volatile.Read(ref s.WriteWaitTicks);
            c += Volatile.Read(ref s.SlowWriteWaits);
            d += Volatile.Read(ref s.CacheHits);
            e += Volatile.Read(ref s.CacheMisses);
            f += Volatile.Read(ref s.CacheEvictions);
            g += Volatile.Read(ref s.SqliteWrites);
            h += Volatile.Read(ref s.SqliteWaitTicks);
            k += Volatile.Read(ref s.CacheByteEvictions);
        }
        return new(a, b, c, d, e, f, g, h, k);
    }
}

/// <summary>Sayaçların bir anki değeri; iki okumanın farkı bir aralığın değeridir.</summary>
public readonly record struct NodeCountersSnapshot(
    long WriteWaits, long WriteWaitTicks, long SlowWriteWaits,
    long FlowCacheHits, long FlowCacheMisses, long FlowCacheEvictions,
    long SqliteWrites, long SqliteWaitTicks, long FlowCacheByteEvictions = 0)
{
    public static NodeCountersSnapshot operator -(NodeCountersSnapshot a, NodeCountersSnapshot b) => Subtract(a, b);

    public static NodeCountersSnapshot Subtract(NodeCountersSnapshot a, NodeCountersSnapshot b) => new(
        a.WriteWaits - b.WriteWaits, a.WriteWaitTicks - b.WriteWaitTicks, a.SlowWriteWaits - b.SlowWriteWaits,
        a.FlowCacheHits - b.FlowCacheHits, a.FlowCacheMisses - b.FlowCacheMisses, a.FlowCacheEvictions - b.FlowCacheEvictions,
        a.SqliteWrites - b.SqliteWrites, a.SqliteWaitTicks - b.SqliteWaitTicks,
        a.FlowCacheByteEvictions - b.FlowCacheByteEvictions);
}
