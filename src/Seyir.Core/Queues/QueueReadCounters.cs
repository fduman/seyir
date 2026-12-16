using System.Numerics;

namespace Seyir.Core.Queues;

/// <summary>Bir cell kuyruğu okumasını hangi karar yaptı.</summary>
public enum QueueReadReason : byte
{
    /// <summary>Hemen işlenen kuyruk: konumun üstünde task yazıldığı bildirildi.</summary>
    Notified = 0,

    /// <summary>Hemen işlenen kuyruk: zorunlu okuma (ilk tur, bekleme süresi doldu, dolu sayfanın devamı, hata sonrası).</summary>
    Forced = 1,

    /// <summary>Alarm kuyruğu: zamanı gelmiş alarmlar.</summary>
    Due = 2,

    /// <summary>Alarm kuyruğu: bir sonraki alarmın zamanını öğrenmek için tek kayıtlık yoklama.</summary>
    NextAlarm = 3,
}

/// <summary>Bir kuyruk türü ve neden için kümülatif okuma sayıları.</summary>
/// <param name="Reads">Okuma çağrıları.</param>
/// <param name="EmptyReads">Hiç task döndürmeyen okumalar.</param>
/// <param name="Tasks">Okumaların döndürdüğü task'lar.</param>
public readonly record struct QueueReadSample(CellQueueKind Kind, QueueReadReason Reason, long Reads, long EmptyReads, long Tasks);

/// <summary>
/// Cell kuyruğu okumalarının tür ve nedene göre kümülatif sayaçları (kalıcı metrik: <c>seyir_queue_reads</c>). Veritabanı
/// yükünün ne kadarının okumadan, hangi döngüden ve ne kadarının boş okumalardan geldiğini gösterir. Bir düğümün bütün
/// cell'leri aynı örneği paylaşır (<see cref="NodeCounters.QueueReads"/>).
/// </summary>
/// <remarks>
/// <see cref="NodeCounters"/> gibi işlemci başına şeritlidir: her şerit kendi 512 baytında (48 sayaç), paralel cell'ler aynı
/// cache satırını birbirinden çekmez. Okuma bütün şeritleri toplar.
/// </remarks>
public sealed class QueueReadCounters
{
    private const int Kinds = 5; // CellQueueKind: Dispatch, Alarm, Catalog, Relay, Outbound (1..5)
    private const int Reasons = 4;
    private const int Slots = Kinds * Reasons;
    private const int Width = 64; // üç sayaç grubu (3 × 20) ve dolgu

    private readonly long[] _values;
    private readonly int _mask;

    public QueueReadCounters()
    {
        int stripes = (int)Math.Min(16, BitOperations.RoundUpToPowerOf2((uint)Environment.ProcessorCount));
        _mask = stripes - 1;
        _values = new long[stripes * Width];
    }

    /// <summary>Bir okuma <paramref name="tasks"/> task döndürdü.</summary>
    public void Record(CellQueueKind kind, QueueReadReason reason, int tasks)
    {
        int k = (int)kind - 1;
        if ((uint)k >= Kinds || (uint)reason >= Reasons)
        {
            return;
        }
        int slot = k * Reasons + (int)reason;
        int stripe = (Thread.GetCurrentProcessorId() & _mask) * Width;
        Interlocked.Increment(ref _values[stripe + slot]);
        if (tasks == 0)
        {
            Interlocked.Increment(ref _values[stripe + Slots + slot]);
        }
        else
        {
            Interlocked.Add(ref _values[stripe + 2 * Slots + slot], tasks);
        }
    }

    /// <summary>Hiç okuma yapılmamış tür/neden çiftleri dönmez.</summary>
    public IReadOnlyList<QueueReadSample> Read()
    {
        var samples = new List<QueueReadSample>(8);
        for (int slot = 0; slot < Slots; slot++)
        {
            long reads = 0, empty = 0, tasks = 0;
            for (int stripe = 0; stripe < _values.Length; stripe += Width)
            {
                reads += Volatile.Read(ref _values[stripe + slot]);
                empty += Volatile.Read(ref _values[stripe + Slots + slot]);
                tasks += Volatile.Read(ref _values[stripe + 2 * Slots + slot]);
            }
            if (reads > 0)
            {
                samples.Add(new QueueReadSample((CellQueueKind)(slot / Reasons + 1), (QueueReadReason)(slot % Reasons), reads, empty, tasks));
            }
        }
        return samples;
    }
}
