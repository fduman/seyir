using Seyir.Protocol.Persistence;

namespace Seyir.Core.Queues;

/// <summary>Bir alarmın işlenme sonucu.</summary>
public enum AlarmOutcome : byte
{
    /// <summary>Alarm işlendi (timer tetiklendi, zaman aşımı yazıldı, silme yapıldı).</summary>
    Handled = 0,

    /// <summary>Alarmın beklediği şey artık yok (turn ya da step bitmiş, timer iptal); hiçbir şey yazılmadı.</summary>
    Stale = 1,

    /// <summary>Run kapanmış.</summary>
    Closed = 2,

    /// <summary>Run bulunamadı (silinmiş).</summary>
    NotFound = 3,

    /// <summary>Ertelendi, cell kaybedildi ya da hata (aralık yeniden işlenir).</summary>
    Other = 4,
}

/// <summary>Bir alarm türü, sonucu ve flow'un nereden geldiği için kümülatif sayılar.</summary>
/// <param name="Cached">İşlemeye başlarken flow önbellekte miydi; değilse veritabanından yüklendi (ya da hiç bulunamadı).</param>
/// <param name="Count">İşlenen alarmlar.</param>
/// <param name="Ticks">İşlemede geçen toplam süre (<see cref="TimeSpan.Ticks"/>).</param>
public readonly record struct AlarmOutcomeSample(AlarmRecord.WorkOneofCase Kind, AlarmOutcome Outcome, bool Cached, long Count, long Ticks);

/// <summary>
/// Alarm kuyruğunun işlediği alarmların tür, sonuç ve kaynak (önbellek ya da veritabanı) kırılımında kümülatif sayaçları
/// (kalıcı metrik: <c>seyir_alarm_tasks</c>, <c>seyir_alarm_task_time</c>). Alarm kuyruğu geride kaldığında zamanın
/// bayat alarmlara ve veritabanından yüklenen flow'lara mı gittiğini gösterir. Bir düğümün bütün cell'leri aynı örneği
/// paylaşır (<see cref="NodeCounters.AlarmOutcomes"/>).
/// </summary>
/// <remarks>
/// Alarm başına iki <see cref="Interlocked"/> artırma; düğüm başına saniyede birkaç bin alarmda şeritlemeye gerek yok.
/// </remarks>
public sealed class AlarmOutcomeCounters
{
    private const int FirstCase = (int)AlarmRecord.WorkOneofCase.Timer; // oneof alan numaraları 10'dan başlar
    private const int Kinds = 16; // 0: tanınmayan; 1..15: FirstCase..FirstCase+14
    private const int Outcomes = 5;
    private const int Slots = Kinds * Outcomes * 2;

    private readonly long[] _counts = new long[Slots];
    private readonly long[] _ticks = new long[Slots];

    public void Record(AlarmRecord.WorkOneofCase kind, AlarmOutcome outcome, bool cached, TimeSpan elapsed)
    {
        int slot = Slot(KindIndex(kind), outcome, cached);
        Interlocked.Increment(ref _counts[slot]);
        Interlocked.Add(ref _ticks[slot], elapsed.Ticks);
    }

    /// <summary>Hiç alarm işlenmemiş tür/sonuç/kaynak üçlüleri dönmez.</summary>
    public IReadOnlyList<AlarmOutcomeSample> Read()
    {
        var samples = new List<AlarmOutcomeSample>(8);
        for (int k = 0; k < Kinds; k++)
        {
            for (int o = 0; o < Outcomes; o++)
            {
                foreach (bool cached in (ReadOnlySpan<bool>)[true, false])
                {
                    int slot = Slot(k, (AlarmOutcome)o, cached);
                    long count = Volatile.Read(ref _counts[slot]);
                    if (count > 0)
                    {
                        var kind = k == 0 ? AlarmRecord.WorkOneofCase.None : (AlarmRecord.WorkOneofCase)(FirstCase + k - 1);
                        samples.Add(new AlarmOutcomeSample(kind, (AlarmOutcome)o, cached, count, Volatile.Read(ref _ticks[slot])));
                    }
                }
            }
        }
        return samples;
    }

    private static int KindIndex(AlarmRecord.WorkOneofCase kind)
    {
        int i = (int)kind - FirstCase + 1;
        return i is >= 1 and < Kinds ? i : 0;
    }

    private static int Slot(int kind, AlarmOutcome outcome, bool cached) => ((kind * Outcomes) + (int)outcome) * 2 + (cached ? 1 : 0);
}
