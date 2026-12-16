namespace Seyir.Core.Queues;

/// <summary>Cell içi kuyruk türleri (Temporal: history task kategorileri).</summary>
public enum CellQueueKind : byte
{
    /// <summary>Hemen işlenir, task_id sırasıyla (Temporal: transfer).</summary>
    Dispatch = 1,
    /// <summary>Zamanı gelince işlenir, (fire_at, task_id) sırasıyla (Temporal: timer).</summary>
    Alarm = 2,
    /// <summary>Catalog (visibility) güncellemeleri.</summary>
    Catalog = 3,
    /// <summary>
    /// Başka flow'lara teslim (dış signal, dış iptal; Temporal'da transfer kuyruğunun parçası). Hemen işlenir; dispatch'ten
    /// ayrıdır: yavaş ya da devredilmekte olan bir hedef cell, worker'lara iş dağıtımını bekletmesin.
    /// </summary>
    Relay = 4,
    /// <summary>
    /// Nexus çağrıları (Temporal: outbound): her biri worker'ın cevabını saniyelerce bekleyebilir. Relay'den ayrıdır: yavaş bir
    /// handler signal ve child teslimini bekletmesin. İşleyicisi <see cref="OutboundProcessor"/>.
    /// </summary>
    Outbound = 5,
}

/// <summary>
/// Park edilmiş (art arda işlenemeyen) task'lar asıl kuyruğun türünü korur: tür = 0x40 | asıl tür. Okuyucular bu
/// türleri okumaz; UI ve operatör araçları (Faz 5) inceleyip yeniden kuyruğa koyar.
/// </summary>
public static class ParkedQueueKind
{
    public const byte Flag = 0x40;

    public static CellQueueKind Of(CellQueueKind kind) => (CellQueueKind)(Flag | (byte)kind);
}

/// <summary>
/// Kuyruk anahtarı. Hemen kuyruklarda FireAtTicks = 0'dır.
/// readonly struct: kuyruk okuyucularında kutulama ve allocation yok.
/// </summary>
public readonly record struct QueueKey(long FireAtTicks, long TaskId) : IComparable<QueueKey>
{
    public static readonly QueueKey Min = new(0, 0);
    public static readonly QueueKey Max = new(long.MaxValue, long.MaxValue);

    public int CompareTo(QueueKey other)
    {
        int c = FireAtTicks.CompareTo(other.FireAtTicks);
        return c != 0 ? c : TaskId.CompareTo(other.TaskId);
    }

    public static bool operator <(QueueKey a, QueueKey b) => a.CompareTo(b) < 0;
    public static bool operator >(QueueKey a, QueueKey b) => a.CompareTo(b) > 0;
    public static bool operator <=(QueueKey a, QueueKey b) => a.CompareTo(b) <= 0;
    public static bool operator >=(QueueKey a, QueueKey b) => a.CompareTo(b) >= 0;
}

/// <summary>
/// Epoch'a bağlı task ID blokları (Temporal: rangeID &lt;&lt; rangeSizeBits).
/// İki farklı epoch'un sahibi asla aynı task ID'yi üretemez.
/// Tek cell yazarı tarafından kullanılır; kilit gerektirmez.
/// </summary>
public sealed class TaskIdBlock
{
    private long _next;
    private readonly long _exclusiveMax;

    public TaskIdBlock(Epoch epoch, int blockBits)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(blockBits, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(blockBits, 40);
        ArgumentOutOfRangeException.ThrowIfLessThan(epoch.Value, 1L);
        _next = epoch.Value << blockBits;
        _exclusiveMax = (epoch.Value + 1) << blockBits;
    }

    public long Remaining => _exclusiveMax - _next;

    /// <summary>Sıradaki ayrılacak ID (okuma sınırı hesabı için).</summary>
    public long Next => _next;

    /// <summary>Blok bittiyse false döner; çağıran kirayı yenileyip yeni blok almalı.</summary>
    public bool TryNext(out long taskId)
    {
        if (_next >= _exclusiveMax)
        {
            taskId = 0;
            return false;
        }
        taskId = _next++;
        return true;
    }

    /// <summary>Ardışık <paramref name="count"/> ID ayırır: [start, start + count).</summary>
    public bool TryReserve(int count, out long start)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(count, 1);
        if (_exclusiveMax - _next < count)
        {
            start = 0;
            return false;
        }
        start = _next;
        _next += count;
        return true;
    }
}

/// <summary>
/// Kuyruk aralığı doğrulaması (Mongo plugin dersi: üst sınırı 0 ya da boş gelen bir aralık silme çağrısı
/// bütün kuyruğu silmemeli). Her store, aralık silmeden önce bunu çağırır.
/// </summary>
public static class QueueRange
{
    public static void Validate(QueueKey inclusiveMin, QueueKey exclusiveMax)
    {
        if (exclusiveMax == default || exclusiveMax == QueueKey.Max)
        {
            throw new ArgumentOutOfRangeException(nameof(exclusiveMax), exclusiveMax, "Unbounded queue range is not allowed.");
        }
        if (exclusiveMax <= inclusiveMin)
        {
            throw new ArgumentOutOfRangeException(nameof(exclusiveMax), exclusiveMax, $"Empty or inverted queue range [{inclusiveMin}, {exclusiveMax}).");
        }
    }
}
