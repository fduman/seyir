using System.Globalization;
using Seyir.Protocol.Admin;

namespace Seyir.Features.Diagnostics;

/// <summary>
/// Küme darboğaz kuralları (saf): küme görüntüsünden (<see cref="DescribeClusterResponse"/>) ve düğümlerin yük
/// örneklerinden (<see cref="NodeLoad"/>) bulgular. Yük kuralları son <see cref="Window"/> örneğe bakar ve koşulun en az
/// <see cref="MinHits"/> örnekte sağlanmasını ister: tek bir sıçrama bulgu üretmez, kısa bir düzelme bulguyu silmez.
/// Eşikler sabittir.
/// </summary>
public static class ClusterRules
{
    public const int Window = 3;
    public const int MinHits = 2;

    public const double ThreadPoolDelayWarnMs = 100;
    public const double ThreadPoolDelayCriticalMs = 1_000;
    public const double CpuHighPercent = 85;
    public const double GcPausePercent = 10;
    public const double StoreSlowMs = 100;
    public const double StoreVerySlowMs = 1_000;
    public const double RpcSlowMs = 500;
    public const double ScheduleToStartSlowMs = 1_000;
    public const double DbPoolBusyRatio = 0.9;

    public static IReadOnlyList<Finding> Evaluate(DescribeClusterResponse cluster, IReadOnlyList<NodeLoad> loads)
    {
        ArgumentNullException.ThrowIfNull(cluster);
        ArgumentNullException.ThrowIfNull(loads);
        var findings = new List<Finding>();
        Membership(cluster, findings);
        Cells(cluster, findings);
        var members = cluster.Members.ToDictionary(m => m.NodeId, StringComparer.Ordinal);
        foreach (var load in loads)
        {
            if (!load.Observed)
            {
                if (members.TryGetValue(load.NodeId, out var m) && m.Reachability == Reachability.Reachable)
                {
                    findings.Add(Make("node.load_unobserved", FindingSeverity.Info, load.NodeId, "Düğümün yükü okunamadı",
                        $"{load.Error}", "Düğüm eski bir sürümse yükseltin; değilse birkaç saniye sonra yeniden deneyin."));
                }
                continue;
            }
            Load(load.NodeId, load.Samples, findings);
        }
        return [.. findings.OrderByDescending(f => f.Severity)];
    }

    private static void Membership(DescribeClusterResponse cluster, List<Finding> findings)
    {
        foreach (var m in cluster.Members)
        {
            switch (m.Reachability)
            {
                case Reachability.Unreachable:
                case Reachability.OtherProcess:
                    findings.Add(Make("cluster.node_unreachable", FindingSeverity.Critical, m.NodeId, "Düğüme ulaşılamıyor",
                        m.Reachability == Reachability.OtherProcess
                            ? $"{m.Address} adresinde bu üyelik kaydının süreci yok (yeniden başlamış ya da adres çakışıyor): {m.UnreachableDetail}."
                            : $"Üyelik kaydı canlı ama iç porttan cevap vermiyor: {m.UnreachableDetail}.",
                        "Düğüm kapandıysa kaydı süresi dolunca düşer ve cell'leri devredilir. Çalışıyorsa iç portun (adres, güvenlik duvarı) diğer düğümlerden erişilebilir olduğunu ve sürecin donmadığını kontrol edin.",
                        ("iç adres", m.Address, "")));
                    continue;
                case Reachability.Unsupported:
                    findings.Add(Make("cluster.node_old_version", FindingSeverity.Info, m.NodeId, "Düğüm eski sürüm",
                        "Düğüm durum sorgusunu bilmiyor; cell'leri ve yükü görünmüyor.", "Düğümü diğerleriyle aynı sürüme yükseltin."));
                    continue;
                case Reachability.Reachable:
                    break;
                default:
                    continue;
            }
            if (m.Draining)
            {
                findings.Add(Make("cluster.node_draining", FindingSeverity.Info, m.NodeId, "Düğüm kapanıyor",
                    "Düğüm cell'lerini bırakıyor; yeni iş almıyor.", "Planlı bir kapatma ise bir şey yapmanız gerekmez."));
                continue;
            }
            if (!m.Ready)
            {
                findings.Add(Make("cluster.node_not_ready", FindingSeverity.Warning, m.NodeId, "Düğüm hazır değil",
                    "Düğüm cevap veriyor ama bileşenlerini henüz kurmadı (açılıyor ya da veritabanına ulaşamıyor).",
                    "Açılış birkaç saniyeden uzun sürüyorsa düğümün loglarında veritabanı ve migration hatalarına bakın."));
                continue;
            }
            if (!m.MembershipFresh || !m.Listed)
            {
                findings.Add(Make("cluster.membership_stale", FindingSeverity.Warning, m.NodeId, "Düğümün üyelik görüntüsü bayat",
                    !m.Listed ? "Düğümün canlı üyelik kaydı yok; heartbeat yazamıyor olabilir." : "Düğüm üyeliği zamanında tazeleyemedi; bu sürede hiçbir cell'e sahip sayılmaz.",
                    "Veritabanına erişimi ve gecikmesini kontrol edin; düğümün saatinin ve thread pool'unun sağlıklı olduğuna bakın."));
            }
            if (m.CellCount != cluster.CellCount && cluster.CellCount > 0)
            {
                findings.Add(Make("cluster.cell_count_mismatch", FindingSeverity.Critical, m.NodeId, "Düğümün cell sayısı farklı",
                    $"Düğüm {m.CellCount} cell biliyor, küme {cluster.CellCount}.", "Cell sayısı kümenin ilk açılışında sabitlenir; düğümün yapılandırmasını düzeltip yeniden başlatın.",
                    ("düğüm", Int(m.CellCount), Int(cluster.CellCount))));
            }
        }
    }

    private static void Cells(DescribeClusterResponse cluster, List<Finding> findings)
    {
        var unheld = cluster.Cells.Where(c => c.OwnerKnown && !c.Holders.Any(h => !h.Stopping)).Select(c => c.Cell).ToList();
        if (unheld.Count > 0)
        {
            findings.Add(Make("cluster.cells_unheld", FindingSeverity.Warning, "", "Sahipsiz cell'ler",
                $"{unheld.Count} cell'in kirasını tutan düğüm yok; bu cell'lerdeki workflow'lar devralınana kadar ilerlemez.",
                "Üyelik değişince birkaç saniye olağandır. Sürerse halkadaki sahip düğümün loglarında cell devralma hatalarına (seyir_cell_lease_errors) bakın.",
                ("cell", Sample(unheld), ""), ("sayı", Int(unheld.Count), "> 0")));
        }
        var contested = cluster.Cells.Where(c => c.Holders.Count(h => !h.Stopping) > 1).Select(c => c.Cell).ToList();
        if (contested.Count > 0)
        {
            findings.Add(Make("cluster.cells_contested", FindingSeverity.Warning, "", "Birden çok düğümün tuttuğunu bildirdiği cell'ler",
                $"{contested.Count} cell için birden çok düğüm kira bildiriyor. Yazmaları epoch fence'i korur; ama devir uzarsa bu cell'ler yavaşlar.",
                "Üyelik değişiminin hemen ardından olağandır. Sürerse düğümlerin üyelik görüntüleri ayrışmış olabilir: bayat üyelik bulgularına bakın.",
                ("cell", Sample(contested), ""), ("sayı", Int(contested.Count), "> 0")));
        }
        var held = cluster.Members.Where(m => m.Reachability == Reachability.Reachable && m.Ready && !m.Draining)
            .Select(m => (m.NodeId, Count: m.HostedCells.Count(c => c.HasEpoch && !c.Stopping))).ToList();
        if (held.Count >= 2 && cluster.CellCount >= held.Count * 4)
        {
            var max = held.MaxBy(h => h.Count);
            var min = held.MinBy(h => h.Count);
            if (max.Count > 2 * Math.Max(min.Count, 1) && max.Count - min.Count >= 4)
            {
                findings.Add(Make("cluster.cell_imbalance", FindingSeverity.Info, max.NodeId, "Cell'ler düğümlere dengesiz dağılmış",
                    $"{max.NodeId} {max.Count} cell tutuyor, {min.NodeId} {min.Count}. Yük cell'lere göre dağıldığından en yüklü düğüm darboğaz olabilir.",
                    "Yeni katılan düğüm cell'leri birkaç saniyede devralır; sürerse halkanın görüntüsünü ve cell devralma hatalarını kontrol edin.",
                    ("en çok", Int(max.Count), ""), ("en az", Int(min.Count), "")));
            }
        }
    }

    private static void Load(string node, Google.Protobuf.Collections.RepeatedField<LoadSample> all, List<Finding> findings)
    {
        var w = all.Skip(Math.Max(0, all.Count - Window)).ToList();
        if (w.Count == 0)
        {
            return;
        }
        var last = w[^1];

        if (Hits(w, s => s.ThreadPoolDelayMs >= ThreadPoolDelayWarnMs))
        {
            bool critical = Hits(w, s => s.ThreadPoolDelayMs >= ThreadPoolDelayCriticalMs);
            findings.Add(Make("node.thread_pool_starved", critical ? FindingSeverity.Critical : FindingSeverity.Warning, node,
                "Thread pool tıkanmış",
                $"Thread pool'a konan bir işin başlaması {Ms(Max(w, s => s.ThreadPoolDelayMs))} sürdü; RPC'ler, poll'lar ve cell işleri gecikiyor.",
                "Genellikle senkron bekleme (.Result, .Wait(), kilit içinde I/O) ya da uzun CPU işi thread'leri tutar. dotnet-stack ile bekleyen thread'lere bakın; "
                + "geçici çare olarak ThreadPool.SetMinThreads artırılabilir.",
                ("gecikme", Ms(last.ThreadPoolDelayMs), $">= {Ms(ThreadPoolDelayWarnMs)}"), ("kuyruktaki iş", Int(last.ThreadPoolQueue), ""),
                ("thread", Int(last.ThreadPoolThreads), "")));
        }
        if (Hits(w, s => s.CpuPercent >= CpuHighPercent))
        {
            findings.Add(Make("node.cpu_high", FindingSeverity.Warning, node, "İşlemci dolu",
                $"Süreç işlemcinin %{Pct(last.CpuPercent)}'ini kullanıyor; gecikmeler artabilir.",
                "Yük dengesizse (cell dağılımı) dengeleyin ya da düğüm ekleyin; GC baskısı da yüksekse ayırma hızına bakın.",
                ("işlemci", "%" + Pct(last.CpuPercent), $">= %{Pct(CpuHighPercent)}")));
        }
        if (Hits(w, s => s.GcPausePercent >= GcPausePercent))
        {
            findings.Add(Make("node.gc_pressure", FindingSeverity.Warning, node, "GC baskısı yüksek",
                $"Zamanın %{Pct(last.GcPausePercent)}'i GC duraklamasında geçiyor; ayırma hızı {Num(last.AllocatedMbPerSecond)} MB/sn.",
                "Bellek sınırına yaklaşılmış ya da ayırma hızı yüksek olabilir: düğümün bellek sınırını ve flow cache boyutunu kontrol edin; Server GC açık mı bakın.",
                ("GC duraklaması", "%" + Pct(last.GcPausePercent), $">= %{Pct(GcPausePercent)}"), ("çalışma kümesi", Num(last.WorkingSetMb) + " MB", "")));
        }
        if (Hits(w, s => s.StoreP95Ms >= StoreSlowMs))
        {
            bool critical = Hits(w, s => s.StoreP95Ms >= StoreVerySlowMs);
            findings.Add(Make("node.store_slow", critical ? FindingSeverity.Critical : FindingSeverity.Warning, node, "Veritabanı yavaş",
                $"Store çağrılarının p95 süresi {Ms(Max(w, s => s.StoreP95Ms))}; her workflow adımı bu kadar gecikiyor.",
                "Veritabanının işlemci, disk ve kilit beklemelerine bakın. Bağlantı havuzu da doluysa sorun havuz beklemesidir (aşağıdaki bulgu).",
                ("store p95", Ms(last.StoreP95Ms), $">= {Ms(StoreSlowMs)}"), ("store çağrısı", Num(last.StorePerSecond) + " /sn", "")));
        }
        long storeErrors = w.Sum(s => s.StoreErrors);
        if (storeErrors > 0)
        {
            findings.Add(Make("node.store_errors", FindingSeverity.Warning, node, "Veritabanı hataları",
                $"Son {Seconds(w)} içinde {storeErrors} store çağrısı hatayla bitti.",
                "Düğümün loglarında hatanın türüne bakın (bağlantı, zaman aşımı, kısıt). Hatalar yeniden denenir ama workflow'ları geciktirir.",
                ("hata", Int(storeErrors), "> 0")));
        }
        if (last.HasDbConnectionsMax && Hits(w, s => s.HasDbConnectionsMax && s.HasDbConnectionsUsed
                && (s.DbConnectionsUsed >= s.DbConnectionsMax * DbPoolBusyRatio || (s.HasDbPendingRequests && s.DbPendingRequests > 0))))
        {
            long timeouts = w.Sum(s => s.HasDbTimeouts ? s.DbTimeouts : 0);
            findings.Add(Make("node.db_pool_exhausted", timeouts > 0 ? FindingSeverity.Critical : FindingSeverity.Warning, node,
                "Veritabanı bağlantı havuzu dolu",
                $"{Num(last.DbConnectionsUsed)}/{Num(last.DbConnectionsMax)} bağlantı kullanımda, {Num(last.DbPendingRequests)} istek bağlantı bekliyor"
                + (timeouts > 0 ? $"; {timeouts} istek bağlantı alamadan zaman aşımına uğradı." : "."),
                "Bağlantı dizesinde Max Pool Size'ı artırın (veritabanının max_connections sınırını aşmadan) ya da uzun süren transaction'ları ve yavaş sorguları bulun.",
                ("kullanımda", $"{Num(last.DbConnectionsUsed)}/{Num(last.DbConnectionsMax)}", $">= %{Pct(DbPoolBusyRatio * 100)}"),
                ("bekleyen", Num(last.DbPendingRequests), "> 0"), ("zaman aşımı", Int(timeouts), "")));
        }
        if (Hits(w, s => s.RpcP95Ms >= RpcSlowMs))
        {
            findings.Add(Make("node.rpc_slow", FindingSeverity.Warning, node, "RPC'ler yavaş",
                $"Long poll dışındaki RPC'lerin p95 süresi {Ms(Max(w, s => s.RpcP95Ms))}.",
                "Veritabanı, thread pool ve işlemci bulgularına bakın; bunlar temizse yavaş RPC'yi trace'lerden (OTLP) bulun.",
                ("RPC p95", Ms(last.RpcP95Ms), $">= {Ms(RpcSlowMs)}"), ("RPC", Num(last.RpcPerSecond) + " /sn", "")));
        }
        long exhausted = w.Sum(s => s.RpcResourceExhausted);
        if (exhausted > 0)
        {
            findings.Add(Make("node.rate_limited", FindingSeverity.Warning, node, "İstekler sınır yüzünden reddediliyor",
                $"Son {Seconds(w)} içinde {exhausted} istek ResourceExhausted ile reddedildi (istemciler yeniden dener).",
                "Namespace RPS sınırlarını ya da istemcinin istek hızını gözden geçirin; lane yazma kuyruğu doluysa task queue teşhisine bakın.",
                ("reddedilen", Int(exhausted), "> 0")));
        }
        if (Hits(w, s => s.ScheduleToStartP95Ms >= ScheduleToStartSlowMs))
        {
            findings.Add(Make("node.schedule_to_start_high", FindingSeverity.Warning, node, "Görevler worker'a geç veriliyor",
                $"Zamanlanan görevlerin bir worker'a verilmesi (schedule-to-start) p95 {Ms(Max(w, s => s.ScheduleToStartP95Ms))} sürüyor.",
                "Genellikle worker kapasitesi yetersizdir: Task Queue'lar sayfasında backlog'u ve worker'ları olan kuyruğu bulun.",
                ("schedule-to-start p95", Ms(last.ScheduleToStartP95Ms), $">= {Ms(ScheduleToStartSlowMs)}")));
        }
        long parked = all.Sum(s => s.ParkedTasks);
        if (parked > 0)
        {
            findings.Add(Make("node.tasks_parked", FindingSeverity.Critical, node, "Park edilen task'lar var",
                $"Son {Seconds(all)} içinde {parked} kuyruk task'ı defalarca başarısız olup park edildi; ilgili workflow'lar elle müdahale bekliyor.",
                "Düğümün loglarında park nedenine bakın (task_terminal_failures); sorun giderilince park kuyruğu yeniden işlenebilir.",
                ("park edilen", Int(parked), "> 0")));
        }
        long taskErrors = w.Sum(s => s.TaskErrors);
        if (taskErrors > 0)
        {
            findings.Add(Make("node.task_errors", FindingSeverity.Warning, node, "Kuyruk işleyicisi hata alıyor",
                $"Son {Seconds(w)} içinde {taskErrors} kuyruk sayfası hatayla yeniden denendi; zamanlayıcılar ve görev dağıtımı gecikebilir.",
                "Düğümün loglarında task_category'ye göre hatalara bakın; genellikle veritabanı ya da diğer düğüme ulaşma hatasıdır.",
                ("hata", Int(taskErrors), "> 0")));
        }
        if (Hits(w, s => (s.HasHttpQueuedRequests && s.HttpQueuedRequests > 0) || (s.HasHttpQueuedConnections && s.HttpQueuedConnections > 0)))
        {
            findings.Add(Make("node.http_queued", FindingSeverity.Warning, node, "Bağlantılar ve istekler kuyrukta",
                $"Kestrel'de {Num(last.HttpQueuedConnections)} bağlantı ve {Num(last.HttpQueuedRequests)} istek işlenmeyi bekliyor.",
                "Sunucu gelen isteklere yetişemiyor: thread pool ve işlemci bulgularına bakın; Kestrel'in bağlantı ve HTTP/2 akış sınırlarını kontrol edin.",
                ("kuyruktaki istek", Num(last.HttpQueuedRequests), "> 0"), ("kuyruktaki bağlantı", Num(last.HttpQueuedConnections), "> 0")));
        }
    }

    private static bool Hits(List<LoadSample> window, Func<LoadSample, bool> condition) =>
        window.Count(condition) >= Math.Min(MinHits, window.Count);

    private static double Max(List<LoadSample> window, Func<LoadSample, double> value) => window.Max(value);

    private static Finding Make(string code, FindingSeverity severity, string node, string title, string detail, string recommendation,
        params (string Signal, string Value, string Threshold)[] evidence)
    {
        var finding = new Finding
        {
            Code = code, Severity = severity, Scope = node.Length > 0 ? $"Düğüm {node}" : "Küme", Title = title, Detail = detail,
            Recommendation = recommendation, NodeId = node,
        };
        finding.Evidence.AddRange(evidence.Select(e => new Evidence { Signal = e.Signal, Value = e.Value, Threshold = e.Threshold }));
        return finding;
    }

    private static string Sample(List<int> cells) =>
        string.Join(", ", cells.Take(8).Select(c => c.ToString(CultureInfo.InvariantCulture))) + (cells.Count > 8 ? ", …" : "");

    private static string Seconds(IList<LoadSample> window)
    {
        double s = window.Sum(x => x.Interval?.ToTimeSpan().TotalSeconds ?? 0);
        return s >= 120 ? string.Create(CultureInfo.InvariantCulture, $"{s / 60:0} dk") : string.Create(CultureInfo.InvariantCulture, $"{s:0} sn");
    }

    private static string Int(long value) => value.ToString(CultureInfo.InvariantCulture);

    private static string Num(double value) => string.Create(CultureInfo.InvariantCulture, $"{value:0.#}");

    private static string Pct(double value) => string.Create(CultureInfo.InvariantCulture, $"{value:0}");

    private static string Ms(double value) => value >= 1_000
        ? string.Create(CultureInfo.InvariantCulture, $"{value / 1000:0.#} sn")
        : string.Create(CultureInfo.InvariantCulture, $"{value:0} ms");
}
