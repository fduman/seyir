using Seyir.Core.Ports;

namespace Seyir.Core.Lanes;

/// <summary>
/// Task queue bölümleri (Temporal: task queue partitions). Her bölüm ayrı bir lane'dir ve halkada ayrı bir düğüme
/// düşebilir; böylece yoğun bir task queue tek düğümün eşleştiricisine sığmak zorunda kalmaz. Bölüm 0'ın adı task
/// queue'nun kendisidir, diğerleri Temporal gibi <c>/_sys/&lt;ad&gt;/&lt;n&gt;</c>. Şimdilik her task queue tek
/// bölümdür (<see cref="Count"/> = 1); çok bölümde bir bölümde iş bulamayan poll'un diğer bölümlere iletilmesi
/// (Temporal: partition forwarding) gerekecek.
/// </summary>
public static class LanePartitions
{
    /// <summary>Sistem bölümlerinin ad öneki; kullanıcı task queue adı bununla başlayamaz.</summary>
    public const string SystemPrefix = Flows.FlowMachine.ReservedTaskQueuePrefix;

    /// <summary>Task queue başına bölüm sayısı (sabit değil: çok bölüm açıldığında ayardan gelecek).</summary>
    public static readonly int Count = 1;

    /// <summary>Task queue adı kullanıcıya açık mı (sistem bölüm adlarıyla çakışmıyor mu).</summary>
    public static bool IsValidName(string taskQueue) =>
        !string.IsNullOrEmpty(taskQueue) && !taskQueue.StartsWith(SystemPrefix, StringComparison.Ordinal);

    /// <summary>Bölümün lane anahtarı.</summary>
    public static LaneKey KeyOf(RealmId realm, string taskQueue, LaneKind kind, int partition)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(partition);
        ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(partition, Count);
        return new LaneKey(realm, partition == 0 ? taskQueue : $"{SystemPrefix}{taskQueue}/{partition}", kind);
    }

    /// <summary>
    /// Yeni işin yazılacağı ya da poll'un bekleyeceği bölüm. Seçimi yalnızca ilk düğüm yapar; iş ya da poll başka
    /// düğüme iletilirse bölüm de taşınır (alıcı yeniden seçerse kendine düşmeyen bölümü seçebilirdi).
    /// </summary>
    public static int Pick() => Count == 1 ? 0 : Random.Shared.Next(Count);

    /// <summary>Bölüm geçerli mi (iletilmiş bir istekten okunan değer için).</summary>
    public static bool IsValidPartition(int partition) => partition >= 0 && partition < Count;

    /// <summary>Lane'in task queue'su (bölüm adından).</summary>
    public static string TaskQueueOf(LaneKey lane)
    {
        string name = lane.Name;
        return name.StartsWith(SystemPrefix, StringComparison.Ordinal) ? name[SystemPrefix.Length..name.LastIndexOf('/')] : name;
    }

    /// <summary>Lane anahtarının bölümü (adından).</summary>
    public static int PartitionOf(LaneKey lane)
    {
        string name = lane.Name;
        if (!name.StartsWith(SystemPrefix, StringComparison.Ordinal))
        {
            return 0;
        }
        int slash = name.LastIndexOf('/');
        return int.TryParse(name.AsSpan(slash + 1), System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out int p) ? p : 0;
    }
}
