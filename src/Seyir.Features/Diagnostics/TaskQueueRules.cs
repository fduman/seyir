using System.Globalization;
using Seyir.Protocol.Admin;

namespace Seyir.Features.Diagnostics;

/// <summary>
/// Task queue teşhis kuralları: bölümlerin gözleminden (<see cref="LanePart"/>) bulgular. Saf fonksiyon; eşikler sabit
/// (yapılandırma F4'te). Bölümler türe göre toplanır: aynı türün bütün bölümleri tek kuyruk gibi değerlendirilir.
/// </summary>
public static class TaskQueueRules
{
    /// <summary>
    /// Bir worker'ın poll'u en çok bu kadar sürer (sunucunun long poll'u 55 sn, SDK'larınki ≈70 sn): bundan uzun süredir poll
    /// gelmiyorsa ve bekleyen poll yoksa worker iş istemiyordur (slotları dolu, takılmış ya da kapanmış).
    /// </summary>
    public static readonly TimeSpan StalePoll = TimeSpan.FromSeconds(75);

    /// <summary>Backlog'un "yetişemiyor" sayılması için en az iş sayısı (birkaç işlik dalgalanma bulgu üretmesin).</summary>
    public const long FallingBehindBacklog = 20;

    /// <summary>Boşta bekleyen poll'ların "fazla" sayıldığı sayı.</summary>
    public const int ManyIdlePollers = 50;

    public static IReadOnlyList<Finding> Evaluate(IReadOnlyList<LanePart> parts)
    {
        ArgumentNullException.ThrowIfNull(parts);
        var findings = new List<Finding>();
        foreach (var unobserved in parts.Where(p => !p.Observed))
        {
            findings.Add(Make("task_queue.partition_unobserved", FindingSeverity.Warning, unobserved.Kind,
                "Bölümün durumu okunamadı",
                $"{Scope(unobserved.Kind)} bölüm {unobserved.Partition}: {(string.IsNullOrEmpty(unobserved.Error) ? "sahibi bilinmiyor" : unobserved.Error)}.",
                "Bölüm el değiştiriyorsa birkaç saniye içinde düzelir; sürerse Küme sayfasında sahibi olan düğümün durumuna bakın.",
                ("sahip", string.IsNullOrEmpty(unobserved.Owner) ? "bilinmiyor" : unobserved.Owner, "")));
        }
        foreach (var kind in new[] { TaskKind.Workflow, TaskKind.Activity })
        {
            var observed = parts.Where(p => p.Kind == kind && p.Observed && p.Stats is not null).Select(p => p.Stats).ToList();
            if (observed.Count > 0)
            {
                Evaluate(kind, Merge(observed), findings);
            }
        }
        return [.. findings.OrderByDescending(f => f.Severity)];
    }

    private static void Evaluate(TaskKind kind, Totals t, List<Finding> findings)
    {
        string what = kind == TaskKind.Workflow ? "workflow görevi" : "activity görevi";
        if (t.Pollers == 0)
        {
            if (t.Backlog > 0)
            {
                findings.Add(Make("task_queue.no_worker", FindingSeverity.Critical, kind,
                    "Görevler bekliyor ama dinleyen worker yok",
                    $"{t.Backlog} {what} sırada; son 5 dakikada bu task queue'yu poll eden (iş isteyen) worker olmadı. Bu kuyruktaki workflow'lar ilerlemiyor.",
                    kind == TaskKind.Workflow
                        ? "Bu task queue'yu dinleyen bir worker başlatın. Worker çalışıyorsa task queue adını (büyük/küçük harf dahil) ve namespace'i kontrol edin."
                        : "Bu activity'leri kaydeden bir worker başlatın. Worker çalışıyor ama yalnızca workflow kaydediyorsa activity'leri de kaydedin; task queue adını ve namespace'i kontrol edin.",
                    ("bekleyen görev", Count(t.Backlog), "> 0"), ("son 5 dk'da poll eden worker", "0", "")));
            }
            return;
        }
        if (t.Backlog > 0 && t.Waiting == 0 && t.SinceLastPoll is { } quiet && quiet > StalePoll)
        {
            findings.Add(Make("task_queue.pollers_stalled", FindingSeverity.Critical, kind,
                "Worker'lar iş istemiyor",
                $"{t.Pollers} worker son 5 dakikada görüldü ama {Seconds(quiet)}'dir hiçbiri poll etmedi; {t.Backlog} {what} sırada bekliyor.",
                "Worker'ların eşzamanlı görev sınırı dolmuş (uzun süren ya da takılan işler slotları tutuyor), worker takılmış ya da kapanmış olabilir. "
                + "Worker loglarına ve slot ayarlarına (ör. MaxConcurrentActivities, MaxConcurrentWorkflowTasks) bakın; gerekirse worker ekleyin.",
                ("son poll'dan beri", Seconds(quiet), $"> {Seconds(StalePoll)}"), ("bekleyen poll", "0", ""), ("bekleyen görev", Count(t.Backlog), "> 0")));
        }
        else if (t.Backlog >= FallingBehindBacklog && t.Waiting == 0 && t.AddRate > t.DispatchRate * 1.1 && t.AddRate > 0)
        {
            findings.Add(Make("task_queue.falling_behind", FindingSeverity.Warning, kind,
                "Worker'lar yetişemiyor",
                $"Görevler verildiğinden hızlı ekleniyor ({Rate(t.AddRate)} eklenen, {Rate(t.DispatchRate)} verilen); {t.Backlog} {what} sırada ve boşta bekleyen poll yok.",
                "Worker sayısını ya da worker başına slot ve poller sayısını artırın. Görevler yavaşsa (dış servis, veritabanı) önce onları inceleyin.",
                ("bekleyen görev", Count(t.Backlog), $">= {FallingBehindBacklog}"), ("eklenme hızı", Rate(t.AddRate), ""), ("verilme hızı", Rate(t.DispatchRate), "")));
        }
        if (t.BusyRate > 0)
        {
            findings.Add(Make("task_queue.lane_busy", FindingSeverity.Warning, kind,
                "Kuyruğun yazma sırası doldu",
                $"Son 30 sn'de saniyede {Rate(t.BusyRate, "")} görev, kuyruğa yazılmayı bekleyenler sınırı aştığı için ertelendi (toplam {Count(t.BusyTotal)}). Görevler kaybolmaz, gecikir.",
                "Veritabanı yazma gecikmesine bakın. Task queue şimdilik tek bölümlü olduğundan çok yoğun işi birden çok task queue'ya bölmek yardımcı olur.",
                ("ertelenen görev hızı", Rate(t.BusyRate), "> 0")));
        }
        if (t.Waiting >= ManyIdlePollers && t.DispatchRate < 0.1 && t.Backlog == 0)
        {
            findings.Add(Make("task_queue.idle_pollers", FindingSeverity.Info, kind,
                "Çok sayıda boşta poller",
                $"{t.Waiting} poll iş bekliyor, iş yok. Bu bir hata değildir.",
                "Bağlantı ve bellek kullanımını azaltmak için worker'ların poller sayısını düşürebilirsiniz.",
                ("bekleyen poll", Count(t.Waiting), $">= {ManyIdlePollers}")));
        }
    }

    private sealed record Totals(long Backlog, double AddRate, double DispatchRate, int Waiting, int Pollers, TimeSpan? SinceLastPoll,
        double BusyRate, long BusyTotal);

    private static Totals Merge(List<LaneStats> stats) => new(
        stats.Sum(s => s.BacklogCount),
        stats.Sum(s => s.AddRate),
        stats.Sum(s => s.DispatchRate),
        stats.Sum(s => s.WaitingPollers),
        stats.SelectMany(s => s.Pollers).Select(p => p.Identity).Distinct(StringComparer.Ordinal).Count(),
        stats.Where(s => s.SinceLastPoll is not null).Select(s => (TimeSpan?)s.SinceLastPoll.ToTimeSpan()).Min(),
        stats.Sum(s => s.BusyRate),
        stats.Sum(s => s.BusyTotal));

    private static Finding Make(string code, FindingSeverity severity, TaskKind kind, string title, string detail, string recommendation,
        params (string Signal, string Value, string Threshold)[] evidence)
    {
        var finding = new Finding { Code = code, Severity = severity, Scope = Scope(kind), Title = title, Detail = detail, Recommendation = recommendation };
        finding.Evidence.AddRange(evidence.Select(e => new Evidence { Signal = e.Signal, Value = e.Value, Threshold = e.Threshold }));
        return finding;
    }

    private static string Scope(TaskKind kind) => kind == TaskKind.Activity ? "Activity görevleri" : "Workflow görevleri";

    private static string Count(long value) => value.ToString(CultureInfo.InvariantCulture);

    private static string Rate(double perSecond, string unit = " /sn") => string.Create(CultureInfo.InvariantCulture, $"{perSecond:0.##}{unit}");

    private static string Seconds(TimeSpan d) => string.Create(CultureInfo.InvariantCulture, $"{(int)d.TotalSeconds} sn");
}
