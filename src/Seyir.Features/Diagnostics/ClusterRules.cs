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
    public const double QueueBehindWarnMs = 5_000;
    public const double QueueBehindCriticalMs = 60_000;
    public const double WriteWaitWarnMs = 20;
    public const long SlowWriteWaitsWarn = 5;
    public const long WriteWaitMinCount = 10;
    public const double SqliteWaitWarnMs = 20;
    public const double FlowCacheMissRatio = 0.2;
    public const long FlowCacheMinLookups = 50;

    public static IReadOnlyList<Finding> Evaluate(DescribeClusterResponse cluster, IReadOnlyList<NodeLoad> loads)
    {
        ArgumentNullException.ThrowIfNull(cluster);
        ArgumentNullException.ThrowIfNull(loads);
        var findings = new List<Finding>();
        Membership(cluster, findings);
        Cells(cluster, findings);
        // Aynı adla iki süreç (yeniden başlatma, yanlış yapılandırma) iki üye olarak gelebilir: biri yeter.
        var members = cluster.Members.GroupBy(m => m.NodeId, StringComparer.Ordinal).ToDictionary(g => g.Key, g => g.First(), StringComparer.Ordinal);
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
        if (Hits(w, s => s.ThreadPoolDelayMs >= ThreadPoolDelayWarnMs))
        {
            var x = Worst(w, s => s.ThreadPoolDelayMs); // kanıt pencerenin en kötü örneğinden (son örnek düzelmiş olabilir)
            bool critical = Hits(w, s => s.ThreadPoolDelayMs >= ThreadPoolDelayCriticalMs);
            findings.Add(Make("node.thread_pool_starved", critical ? FindingSeverity.Critical : FindingSeverity.Warning, node,
                "Thread pool tıkanmış",
                $"Thread pool'a konan bir işin başlaması {Ms(Max(w, s => s.ThreadPoolDelayMs))} sürdü; RPC'ler, poll'lar ve cell işleri gecikiyor.",
                "Genellikle senkron bekleme (.Result, .Wait(), kilit içinde I/O) ya da uzun CPU işi thread'leri tutar. dotnet-stack ile bekleyen thread'lere bakın; "
                + "geçici çare olarak ThreadPool.SetMinThreads artırılabilir.",
                ("gecikme", Ms(x.ThreadPoolDelayMs), $">= {Ms(ThreadPoolDelayWarnMs)}"), ("kuyruktaki iş", Int(x.ThreadPoolQueue), ""),
                ("thread", Int(x.ThreadPoolThreads), "")));
        }
        if (Hits(w, s => s.CpuPercent >= CpuHighPercent))
        {
            var x = Worst(w, s => s.CpuPercent); // kanıt pencerenin en kötü örneğinden (son örnek düzelmiş olabilir)
            findings.Add(Make("node.cpu_high", FindingSeverity.Warning, node, "İşlemci dolu",
                $"Süreç işlemcinin %{Pct(x.CpuPercent)}'ini kullanıyor; gecikmeler artabilir.",
                "Yük dengesizse (cell dağılımı) dengeleyin ya da düğüm ekleyin; GC baskısı da yüksekse ayırma hızına bakın.",
                ("işlemci", "%" + Pct(x.CpuPercent), $">= %{Pct(CpuHighPercent)}")));
        }
        if (Hits(w, s => s.GcPausePercent >= GcPausePercent))
        {
            var x = Worst(w, s => s.GcPausePercent); // kanıt pencerenin en kötü örneğinden (son örnek düzelmiş olabilir)
            findings.Add(Make("node.gc_pressure", FindingSeverity.Warning, node, "GC baskısı yüksek",
                $"Zamanın %{Pct(x.GcPausePercent)}'i GC duraklamasında geçiyor; ayırma hızı {Num(x.AllocatedMbPerSecond)} MB/sn.",
                "Bellek sınırına yaklaşılmış ya da ayırma hızı yüksek olabilir: düğümün bellek sınırını ve flow cache boyutunu kontrol edin; Server GC açık mı bakın.",
                ("GC duraklaması", "%" + Pct(x.GcPausePercent), $">= %{Pct(GcPausePercent)}"), ("çalışma kümesi", Num(x.WorkingSetMb) + " MB", "")));
        }
        if (Hits(w, s => s.StoreP95Ms >= StoreSlowMs))
        {
            var x = Worst(w, s => s.StoreP95Ms); // kanıt pencerenin en kötü örneğinden (son örnek düzelmiş olabilir)
            bool critical = Hits(w, s => s.StoreP95Ms >= StoreVerySlowMs);
            findings.Add(Make("node.store_slow", critical ? FindingSeverity.Critical : FindingSeverity.Warning, node, "Veritabanı yavaş",
                $"Store çağrılarının p95 süresi {Ms(Max(w, s => s.StoreP95Ms))}; her workflow adımı bu kadar gecikiyor.",
                "Veritabanının işlemci, disk ve kilit beklemelerine bakın. Bağlantı havuzu da doluysa sorun havuz beklemesidir (aşağıdaki bulgu).",
                ("store p95", Ms(x.StoreP95Ms), $">= {Ms(StoreSlowMs)}"), ("store çağrısı", Num(x.StorePerSecond) + " /sn", "")));
        }
        long storeErrors = w.Sum(s => s.StoreErrors);
        if (storeErrors > 0)
        {
            findings.Add(Make("node.store_errors", FindingSeverity.Warning, node, "Veritabanı hataları",
                $"Son {Seconds(w)} içinde {storeErrors} store çağrısı hatayla bitti.",
                "Düğümün loglarında hatanın türüne bakın (bağlantı, zaman aşımı, kısıt). Hatalar yeniden denenir ama workflow'ları geciktirir.",
                ("hata", Int(storeErrors), "> 0")));
        }
        if (w.Any(s => s.HasDbConnectionsMax) && Hits(w, s => s.HasDbConnectionsMax && s.HasDbConnectionsUsed
                && (s.DbConnectionsUsed >= s.DbConnectionsMax * DbPoolBusyRatio || (s.HasDbPendingRequests && s.DbPendingRequests > 0))))
        {
            var x = Worst(w, s => s.HasDbConnectionsMax && s.DbConnectionsMax > 0 ? s.DbConnectionsUsed / s.DbConnectionsMax + s.DbPendingRequests : 0); // kanıt pencerenin en kötü örneğinden (son örnek düzelmiş olabilir)
            long timeouts = w.Sum(s => s.HasDbTimeouts ? s.DbTimeouts : 0);
            findings.Add(Make("node.db_pool_exhausted", timeouts > 0 ? FindingSeverity.Critical : FindingSeverity.Warning, node,
                "Veritabanı bağlantı havuzu dolu",
                $"{Num(x.DbConnectionsUsed)}/{Num(x.DbConnectionsMax)} bağlantı kullanımda, {Num(x.DbPendingRequests)} istek bağlantı bekliyor"
                + (timeouts > 0 ? $"; {timeouts} istek bağlantı alamadan zaman aşımına uğradı." : "."),
                "Bağlantı dizesinde Max Pool Size'ı artırın (veritabanının max_connections sınırını aşmadan) ya da uzun süren transaction'ları ve yavaş sorguları bulun.",
                ("kullanımda", $"{Num(x.DbConnectionsUsed)}/{Num(x.DbConnectionsMax)}", $">= %{Pct(DbPoolBusyRatio * 100)}"),
                ("bekleyen", Num(x.DbPendingRequests), "> 0"), ("zaman aşımı", Int(timeouts), "")));
        }
        if (Hits(w, s => s.RpcP95Ms >= RpcSlowMs))
        {
            var x = Worst(w, s => s.RpcP95Ms); // kanıt pencerenin en kötü örneğinden (son örnek düzelmiş olabilir)
            findings.Add(Make("node.rpc_slow", FindingSeverity.Warning, node, "RPC'ler yavaş",
                $"Long poll dışındaki RPC'lerin p95 süresi {Ms(Max(w, s => s.RpcP95Ms))}.",
                "Veritabanı, thread pool ve işlemci bulgularına bakın; bunlar temizse yavaş RPC'yi trace'lerden (OTLP) bulun.",
                ("RPC p95", Ms(x.RpcP95Ms), $">= {Ms(RpcSlowMs)}"), ("RPC", Num(x.RpcPerSecond) + " /sn", "")));
        }
        long exhausted = w.Sum(s => s.RpcResourceExhausted);
        if (exhausted > 0)
        {
            findings.Add(Make("node.rate_limited", FindingSeverity.Warning, node, "İstekler sınır yüzünden reddediliyor",
                $"Son {Seconds(w)} içinde {exhausted} istek ResourceExhausted ile reddedildi (istemciler yeniden dener).",
                "Namespace RPS sınırlarını ya da istemcinin istek hızını gözden geçirin; lane yazma kuyruğu doluysa task queue teşhisine bakın.",
                ("reddedilen", Int(exhausted), "> 0")));
        }
        ScheduleToStart(node, w, findings);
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
        if (Hits(w, s => s.QueueBehindMs >= QueueBehindWarnMs))
        {
            var x = Worst(w, s => s.QueueBehindMs); // kanıt pencerenin en kötü örneğinden (son örnek düzelmiş olabilir)
            bool critical = Hits(w, s => s.QueueBehindMs >= QueueBehindCriticalMs);
            findings.Add(Make("node.queue_behind", critical ? FindingSeverity.Critical : FindingSeverity.Warning, node, "Kuyruk işleyicisi geride",
                $"Cell {x.QueueBehindCell} {QueueName(x.QueueBehindKind)} kuyruğu {Ms(x.QueueBehindMs)}'dir yazılan işlere yetişemiyor; "
                + QueueEffect(x.QueueBehindKind),
                "Kuyruk hatası, yavaş veritabanı ya da thread pool bulgusu varsa önce onu giderin. Hepsi temizse cell'deki yük tek bir sıcak workflow'dan "
                + "geliyor olabilir; düğüm eklemek yükü cell'lere böler.",
                ("geride", Ms(x.QueueBehindMs), $">= {Ms(QueueBehindWarnMs)}"), ("kuyruk", x.QueueBehindKind, ""), ("cell", Int(x.QueueBehindCell), "")));
        }
        if (Hits(w, s => (s.WriteWaits >= WriteWaitMinCount && s.WriteWaitAvgMs >= WriteWaitWarnMs) || s.SlowWriteWaits >= SlowWriteWaitsWarn))
        {
            var x = Worst(w, s => s.WriteWaitAvgMs + s.SlowWriteWaits); // kanıt pencerenin en kötü örneğinden (son örnek düzelmiş olabilir)
            findings.Add(Make("node.write_wait", FindingSeverity.Warning, node, "Cell yazıları sıra bekliyor",
                $"{x.WriteWaits} cell yazısı başlamadan önce ortalama {Ms(x.WriteWaitAvgMs)} bekledi ({x.SlowWriteWaits} yazı 100 ms'den uzun). Yazı bileti task ID "
                + "bloğu dolunca kira yenilenene ve uçuştaki yazılar bitene kadar bekler.",
                "Genellikle kira yenilemesi (veritabanı) yavaştır: store ve bağlantı havuzu bulgularına bakın. Sürekliyse kira hatalarını (seyir_cell_lease_errors) kontrol edin.",
                ("ortalama bekleme", Ms(x.WriteWaitAvgMs), $">= {Ms(WriteWaitWarnMs)}"), ("100 ms'yi aşan", Int(x.SlowWriteWaits), $">= {SlowWriteWaitsWarn}")));
        }
        if (Hits(w, s => s.HasSqliteWriteWaitAvgMs && s.SqliteWriteWaitAvgMs >= SqliteWaitWarnMs))
        {
            var x = Worst(w, s => s.SqliteWriteWaitAvgMs); // kanıt pencerenin en kötü örneğinden (son örnek düzelmiş olabilir)
            findings.Add(Make("node.sqlite_writer_busy", FindingSeverity.Warning, node, "SQLite yazarı darboğaz",
                $"SQLite tek yazarlıdır: yazılar kapıda ortalama {Ms(x.SqliteWriteWaitAvgMs)} bekliyor ({Num(x.SqliteWritesPerSecond)} yazı/sn).",
                "SQLite geliştirme ve küçük kurulumlar içindir; bu yükte PostgreSQL deposuna geçin. Geçici olarak diskin hızını ve WAL dosyasının boyutunu kontrol edin.",
                ("ortalama bekleme", Ms(x.SqliteWriteWaitAvgMs), $">= {Ms(SqliteWaitWarnMs)}"), ("yazı", Num(x.SqliteWritesPerSecond) + " /sn", "")));
        }
        long hits = w.Sum(s => s.FlowCacheHits), misses = w.Sum(s => s.FlowCacheMisses), evictions = w.Sum(s => s.FlowCacheEvictions);
        bool forBytes = w.Sum(s => s.FlowCacheByteEvictions) * 2 > evictions; // atmaların çoğu hangi sınırdan
        if (evictions > 0 && hits + misses >= FlowCacheMinLookups && misses >= (hits + misses) * FlowCacheMissRatio)
        {
            findings.Add(Make("node.flow_cache_churn", FindingSeverity.Warning, node, "Flow önbelleği yetmiyor",
                $"Son {Seconds(w)} içinde flow'ların %{Pct(100.0 * misses / (hits + misses))}'i önbellekte bulunamayıp veritabanından yeniden kuruldu ve "
                + $"{evictions} flow önbellek dolduğu için atıldı. Her yeniden kurma geçmişi okur ve veritabanını yorar.",
                forBytes
                ? "Önbellek sayıdan önce bayt sınırına takılıyor: bekleyen activity girdileri, heartbeat ayrıntıları ya da signal'lar büyük. Seyir:Engine:MaxCachedMegabytes'ı artırın "
                + "(cell başına, varsayılan 16; düğümdeki toplam = değer × tuttuğu cell sayısı, belleği buna göre hesaplayın) ya da büyük veriyi dışarıda saklayıp workflow'a adresini verin."
                : "Seyir:Engine:MaxCachedFlows'u artırın (cell başına, varsayılan 2000, en çok 100000; önbellekteki flow başına ≈ 4 KB; düğümdeki toplam = değer × tuttuğu cell sayısı, "
                + "belleği buna göre hesaplayın); bellek yetmiyorsa düğüm ekleyin.",
                ("ıska oranı", "%" + Pct(100.0 * misses / (hits + misses)), $">= %{Pct(FlowCacheMissRatio * 100)}"), ("atılan", Int(evictions), "> 0")));
        }
        if (Hits(w, s => (s.HasHttpQueuedRequests && s.HttpQueuedRequests > 0) || (s.HasHttpQueuedConnections && s.HttpQueuedConnections > 0)))
        {
            var x = Worst(w, s => s.HttpQueuedRequests + s.HttpQueuedConnections); // kanıt pencerenin en kötü örneğinden (son örnek düzelmiş olabilir)
            findings.Add(Make("node.http_queued", FindingSeverity.Warning, node, "Bağlantılar ve istekler kuyrukta",
                $"Kestrel'de {Num(x.HttpQueuedConnections)} bağlantı ve {Num(x.HttpQueuedRequests)} istek işlenmeyi bekliyor.",
                "Sunucu gelen isteklere yetişemiyor: thread pool ve işlemci bulgularına bakın; Kestrel'in bağlantı ve HTTP/2 akış sınırlarını kontrol edin.",
                ("kuyruktaki istek", Num(x.HttpQueuedRequests), "> 0"), ("kuyruktaki bağlantı", Num(x.HttpQueuedConnections), "> 0")));
        }
    }

    private static string QueueName(string kind) => kind switch
    {
        "dispatch" => "dispatch (görev dağıtımı)",
        "alarm" => "alarm (zamanlayıcı ve zaman aşımı)",
        "relay" => "relay (signal, iptal, child)",
        "catalog" => "catalog (görünürlük)",
        _ => kind,
    };

    private static string QueueEffect(string kind) => kind switch
    {
        "dispatch" => "görevler worker'lara geç veriliyor.",
        "alarm" => "timer'lar ve zaman aşımları geç tetikleniyor.",
        "relay" => "signal, iptal ve child bildirimleri gecikiyor.",
        "catalog" => "workflow listesi ve sayılar geride kalıyor (yürütme etkilenmez).",
        _ => "işler gecikiyor.",
    };

    /// <summary>
    /// Görevler worker'a geç veriliyor. Workflow task'ları ve activity'ler ayrı değerlendirilir (eski düğüm yalnızca toplamı
    /// verir). Sunucu rahatsa (işlemci, thread pool, store, kuyruk işleyicisi eşiklerin altında) darboğaz worker
    /// tarafındadır: hangi görev türü için hangi SDK ayarının artırılacağı söylenir ve en geç verilen task queue gösterilir.
    /// </summary>
    private static void ScheduleToStart(string node, List<LoadSample> w, List<Finding> findings)
    {
        bool split = w.Any(s => s.HasWorkflowTaskScheduleToStartP95Ms || s.HasActivityScheduleToStartP95Ms);
        bool turns = split ? Hits(w, s => s.HasWorkflowTaskScheduleToStartP95Ms && s.WorkflowTaskScheduleToStartP95Ms >= ScheduleToStartSlowMs)
            : Hits(w, s => s.ScheduleToStartP95Ms >= ScheduleToStartSlowMs);
        bool activities = split && Hits(w, s => s.HasActivityScheduleToStartP95Ms && s.ActivityScheduleToStartP95Ms >= ScheduleToStartSlowMs);
        if (!turns && !activities)
        {
            return;
        }
        bool serverBusy = Hits(w, s => s.CpuPercent >= CpuHighPercent) || Hits(w, s => s.ThreadPoolDelayMs >= ThreadPoolDelayWarnMs)
            || Hits(w, s => s.StoreP95Ms >= StoreSlowMs) || Hits(w, s => s.QueueBehindMs >= QueueBehindWarnMs);
        var x = Worst(w, s => s.SlowestScheduleToStartMs); // kanıt pencerenin en kötü örneğinden (son örnek düzelmiş olabilir)
        string what = (turns, activities, split) switch
        {
            (true, true, _) => "Workflow task'ları ve activity'ler",
            (true, false, true) => "Workflow task'ları",
            (false, true, _) => "Activity'ler",
            _ => "Görevler",
        };
        string knobs = (turns && split, activities) switch
        {
            (true, true) => "workflow task ve activity poller'larını ve eşzamanlı slotlarını",
            (true, false) => "workflow task poller'larını ve eşzamanlı workflow task slotlarını",
            (false, true) => "activity poller'larını ve eşzamanlı activity slotlarını",
            _ => "poller'ları ve eşzamanlı slotları",
        };
        string recommendation = serverBusy
            ? "Sunucu da yüklü (işlemci, thread pool, veritabanı ya da kuyruk bulgularına bakın): görevler sunucuda gecikiyor olabilir. "
                + "Sunucu bulguları temizlenince hâlâ sürüyorsa worker kapasitesini artırın."
            : $"Sunucu rahat: darboğaz büyük ihtimalle worker tarafında. Worker'larda {knobs} artırın (.NET SDK: MaxConcurrentWorkflowTaskPolls, "
                + "MaxConcurrentWorkflowTasks, MaxConcurrentActivityTaskPolls, MaxConcurrentActivities; diğer SDK'larda karşılıkları) ya da worker ekleyin. "
                + "Task Queue'lar sayfasında backlog'u ve poller'ları kontrol edin.";
        var evidence = new List<(string, string, string)>();
        if (split)
        {
            if (w.Any(s => s.HasWorkflowTaskScheduleToStartP95Ms))
            {
                evidence.Add(("workflow task p95", Ms(Max(w, s => s.HasWorkflowTaskScheduleToStartP95Ms ? s.WorkflowTaskScheduleToStartP95Ms : 0)), $">= {Ms(ScheduleToStartSlowMs)}"));
            }
            if (w.Any(s => s.HasActivityScheduleToStartP95Ms))
            {
                evidence.Add(("activity p95", Ms(Max(w, s => s.HasActivityScheduleToStartP95Ms ? s.ActivityScheduleToStartP95Ms : 0)), $">= {Ms(ScheduleToStartSlowMs)}"));
            }
        }
        else
        {
            evidence.Add(("schedule-to-start p95", Ms(Max(w, s => s.ScheduleToStartP95Ms)), $">= {Ms(ScheduleToStartSlowMs)}"));
        }
        if (x.SlowestTaskQueue.Length > 0)
        {
            evidence.Add(("en geç verilen", $"{x.SlowestTaskQueue} ({x.SlowestTaskType}) {Ms(x.SlowestScheduleToStartMs)}", ""));
        }
        evidence.Add(("işlemci", "%" + Pct(Max(w, s => s.CpuPercent)), ""));
        if (w.Any(s => s.HasStoreP95Ms))
        {
            evidence.Add(("store p95", Ms(Max(w, s => s.HasStoreP95Ms ? s.StoreP95Ms : 0)), ""));
        }
        var finding = Make("node.schedule_to_start_high", FindingSeverity.Warning, node, $"{what} worker'a geç veriliyor",
            $"Zamanlanmadan bir worker'a verilene kadar geçen süre (schedule-to-start) p95 {Ms(Max(w, s => Slowest(s, turns, activities, split)))}; geciken: {what.ToLowerInvariant()}.",
            recommendation, [.. evidence]);
        finding.TaskQueue = x.SlowestTaskQueue;
        findings.Add(finding);
    }

    private static double Slowest(LoadSample s, bool turns, bool activities, bool split) => !split ? s.ScheduleToStartP95Ms
        : Math.Max(turns && s.HasWorkflowTaskScheduleToStartP95Ms ? s.WorkflowTaskScheduleToStartP95Ms : 0,
            activities && s.HasActivityScheduleToStartP95Ms ? s.ActivityScheduleToStartP95Ms : 0);

    private static bool Hits(List<LoadSample> window, Func<LoadSample, bool> condition) =>
        window.Count >= MinHits && window.Count(condition) >= MinHits; // tek örnek (yeni açılan düğüm) bulgu üretmez

    private static LoadSample Worst(List<LoadSample> window, Func<LoadSample, double> value) => window.MaxBy(value)!;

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
