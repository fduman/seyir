namespace Seyir.Core;

/// <summary>
/// Düğüm genelinde kümülatif iç sayaçlar: yük örnekleyicisi (küme analizi) her örnekte okur ve farkını alır. Sıcak yolda
/// yalnızca <see cref="Interlocked"/> artırımı yapılır; kilit ya da ayırma yoktur. Bir düğümün bütün cell'leri, flow
/// motorları ve SQLite yazarı aynı örneği paylaşır (composition root verir); verilmezse her sahibin kendi örneği vardır
/// ve kimse okumaz.
/// </summary>
public sealed class NodeCounters
{
    /// <summary>Bu süreden uzun süren yazı bileti beklemesi "yavaş" sayılır.</summary>
    public static readonly TimeSpan SlowWriteWait = TimeSpan.FromMilliseconds(100);

    private long _writeWaits;
    private long _writeWaitTicks;
    private long _slowWriteWaits;
    private long _cacheHits;
    private long _cacheMisses;
    private long _cacheEvictions;
    private long _sqliteWrites;
    private long _sqliteWaitTicks;

    /// <summary>Bir cell yazısı bilet (task ID ayırma, kira yenilemesi bitene kadar bekleme) için bu kadar bekledi.</summary>
    public void WriteTicketWaited(TimeSpan wait)
    {
        Interlocked.Increment(ref _writeWaits);
        Interlocked.Add(ref _writeWaitTicks, wait.Ticks);
        if (wait >= SlowWriteWait)
        {
            Interlocked.Increment(ref _slowWriteWaits);
        }
    }

    /// <summary>Flow motoru bir flow'u önbellekte buldu (<paramref name="hit"/>) ya da veritabanından yeniden kurdu.</summary>
    public void FlowCacheLookup(bool hit) => Interlocked.Increment(ref hit ? ref _cacheHits : ref _cacheMisses);

    /// <summary>Önbellek dolduğu için boştaki flow'lar atıldı.</summary>
    public void FlowCacheEvicted(int count) => Interlocked.Add(ref _cacheEvictions, count);

    /// <summary>SQLite'ın tek yazar kapısında bu kadar beklendi.</summary>
    public void SqliteWriterWaited(TimeSpan wait)
    {
        Interlocked.Increment(ref _sqliteWrites);
        Interlocked.Add(ref _sqliteWaitTicks, wait.Ticks);
    }

    public NodeCountersSnapshot Read() => new(
        Interlocked.Read(ref _writeWaits), Interlocked.Read(ref _writeWaitTicks), Interlocked.Read(ref _slowWriteWaits),
        Interlocked.Read(ref _cacheHits), Interlocked.Read(ref _cacheMisses), Interlocked.Read(ref _cacheEvictions),
        Interlocked.Read(ref _sqliteWrites), Interlocked.Read(ref _sqliteWaitTicks));
}

/// <summary>Sayaçların bir anki değeri; iki okumanın farkı bir aralığın değeridir.</summary>
public readonly record struct NodeCountersSnapshot(
    long WriteWaits, long WriteWaitTicks, long SlowWriteWaits,
    long FlowCacheHits, long FlowCacheMisses, long FlowCacheEvictions,
    long SqliteWrites, long SqliteWaitTicks)
{
    public static NodeCountersSnapshot operator -(NodeCountersSnapshot a, NodeCountersSnapshot b) => Subtract(a, b);

    public static NodeCountersSnapshot Subtract(NodeCountersSnapshot a, NodeCountersSnapshot b) => new(
        a.WriteWaits - b.WriteWaits, a.WriteWaitTicks - b.WriteWaitTicks, a.SlowWriteWaits - b.SlowWriteWaits,
        a.FlowCacheHits - b.FlowCacheHits, a.FlowCacheMisses - b.FlowCacheMisses, a.FlowCacheEvictions - b.FlowCacheEvictions,
        a.SqliteWrites - b.SqliteWrites, a.SqliteWaitTicks - b.SqliteWaitTicks);
}
