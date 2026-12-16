using System.Globalization;
using System.Text;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.Schedule.V1;
using Temporalio.Api.Worker.V1;

namespace Seyir.Ui.Services;

/// <summary>Schedule'ların arayüz metni: takvim özeti, politikalar.</summary>
public static class ScheduleText
{
    /// <summary>Takvimin tek satırlık özeti (cron, aralık, yapılandırılmış takvim); boşsa "takvim yok".</summary>
    public static string Spec(ScheduleSpec? spec)
    {
        if (spec is null)
        {
            return "takvim yok";
        }
        var parts = new List<string>();
        parts.AddRange(spec.CronString);
        parts.AddRange(spec.Interval.Select(Interval));
        parts.AddRange(spec.StructuredCalendar.Select(Calendar));
        parts.AddRange(spec.Calendar.Select(c => string.Join(' ', new[] { c.Second, c.Minute, c.Hour, c.DayOfMonth, c.Month, c.DayOfWeek }
            .Select(f => string.IsNullOrEmpty(f) ? "*" : f))));
        return parts.Count == 0 ? "takvim yok" : string.Join(" · ", parts);
    }

    /// <summary>Aralık: "her 5 dk" (+ kaydırma).</summary>
    public static string Interval(IntervalSpec interval)
    {
        ArgumentNullException.ThrowIfNull(interval);
        string every = $"her {UiClock.Brief(interval.Interval?.ToTimeSpan() ?? TimeSpan.Zero)}";
        return interval.Phase is { } phase && phase.ToTimeSpan() > TimeSpan.Zero ? $"{every} (+{UiClock.Brief(phase.ToTimeSpan())})" : every;
    }

    /// <summary>Yapılandırılmış takvim: yalnızca kısıtlanan alanlar ("dk 0 · sa 9 · hafta günü 1–5").</summary>
    public static string Calendar(StructuredCalendarSpec calendar)
    {
        ArgumentNullException.ThrowIfNull(calendar);
        var fields = new List<string>();
        Add(fields, "sn", calendar.Second, 0, 59);
        Add(fields, "dk", calendar.Minute, 0, 59);
        Add(fields, "sa", calendar.Hour, 0, 23);
        Add(fields, "ayın günü", calendar.DayOfMonth, 1, 31);
        Add(fields, "ay", calendar.Month, 1, 12);
        Add(fields, "yıl", calendar.Year, 0, int.MaxValue);
        Add(fields, "hafta günü", calendar.DayOfWeek, 0, 6);
        string text = fields.Count == 0 ? "her saniye" : string.Join(" · ", fields);
        return string.IsNullOrEmpty(calendar.Comment) ? text : $"{text} ({calendar.Comment})";
    }

    private static void Add(List<string> fields, string name, IEnumerable<Temporalio.Api.Schedule.V1.Range> ranges, int min, int max)
    {
        var list = ranges.ToList();
        if (list.Count == 0 || list.All(r => r.Start <= min && Math.Max(r.End, r.Start) >= max && r.Step <= 1))
        {
            return;
        }
        fields.Add($"{name} {string.Join(",", list.Select(Range))}");
    }

    private static string Range(Temporalio.Api.Schedule.V1.Range r)
    {
        var text = new StringBuilder(r.Start.ToString(CultureInfo.InvariantCulture));
        if (r.End > r.Start)
        {
            text.Append('–').Append(r.End.ToString(CultureInfo.InvariantCulture));
        }
        if (r.Step > 1)
        {
            text.Append('/').Append(r.Step.ToString(CultureInfo.InvariantCulture));
        }
        return text.ToString();
    }

    public static string Overlap(ScheduleOverlapPolicy policy) => policy switch
    {
        ScheduleOverlapPolicy.Unspecified or ScheduleOverlapPolicy.Skip => "Atla (önceki sürerken yenisi başlamaz)",
        ScheduleOverlapPolicy.BufferOne => "Bir tane beklet",
        ScheduleOverlapPolicy.BufferAll => "Hepsini beklet",
        ScheduleOverlapPolicy.CancelOther => "Öncekini iptal et",
        ScheduleOverlapPolicy.TerminateOther => "Öncekini sonlandır",
        ScheduleOverlapPolicy.AllowAll => "Hepsine izin ver",
        _ => policy.ToString(),
    };
}

/// <summary>Standalone activity'lerin durum adı ve rengi.</summary>
public static class ActivityText
{
    public static readonly IReadOnlyList<ActivityExecutionStatus> Statuses =
    [
        ActivityExecutionStatus.Running,
        ActivityExecutionStatus.Completed,
        ActivityExecutionStatus.Failed,
        ActivityExecutionStatus.Canceled,
        ActivityExecutionStatus.Terminated,
        ActivityExecutionStatus.TimedOut,
    ];

    public static string Label(ActivityExecutionStatus status) => status switch
    {
        ActivityExecutionStatus.Running => "Çalışıyor",
        ActivityExecutionStatus.Paused => "Duraklatıldı",
        ActivityExecutionStatus.Completed => "Tamamlandı",
        ActivityExecutionStatus.Failed => "Hata",
        ActivityExecutionStatus.Canceled => "İptal edildi",
        ActivityExecutionStatus.Terminated => "Sonlandırıldı",
        ActivityExecutionStatus.TimedOut => "Zaman aşımı",
        _ => "Bilinmiyor",
    };

    public static string Tone(ActivityExecutionStatus status) => status switch
    {
        ActivityExecutionStatus.Running => "running",
        ActivityExecutionStatus.Completed => "ok",
        ActivityExecutionStatus.Failed or ActivityExecutionStatus.TimedOut => "fail",
        ActivityExecutionStatus.Canceled or ActivityExecutionStatus.Terminated or ActivityExecutionStatus.Paused => "warn",
        _ => "muted",
    };

    /// <summary>Durumun sorgudaki adı (<c>ExecutionStatus = 'Running'</c>).</summary>
    public static string QueryName(ActivityExecutionStatus status) => status.ToString();

    public static string RunState(PendingActivityState state) => state switch
    {
        PendingActivityState.Scheduled => "Worker bekleniyor",
        PendingActivityState.Started => "Çalışıyor",
        PendingActivityState.CancelRequested => "İptal istendi",
        PendingActivityState.Paused => "Duraklatıldı",
        PendingActivityState.PauseRequested => "Duraklatma istendi",
        _ => "—",
    };
}

/// <summary>Worker heartbeat'lerinin arayüz metni.</summary>
public static class WorkerText
{
    public static string Status(WorkerStatus status) => status switch
    {
        WorkerStatus.Running => "Çalışıyor",
        WorkerStatus.ShuttingDown => "Kapanıyor",
        WorkerStatus.Shutdown => "Kapandı",
        _ => "Bilinmiyor",
    };

    public static string Tone(WorkerStatus status) => status switch
    {
        WorkerStatus.Running => "ok",
        WorkerStatus.ShuttingDown => "warn",
        _ => "muted",
    };

    /// <summary>Slot kullanımı: "3 / 100" (kullanılan / toplam); bilgi yoksa "—".</summary>
    public static string Slots(WorkerSlotsInfo? slots) => slots is null || slots.CurrentAvailableSlots + slots.CurrentUsedSlots == 0
        ? "—"
        : string.Create(CultureInfo.InvariantCulture, $"{slots.CurrentUsedSlots} / {slots.CurrentAvailableSlots + slots.CurrentUsedSlots}");

    /// <summary>
    /// Anlık poller sayıları: "6 / 6 / 5" (workflow / sticky workflow / activity); heartbeat'te bilgi yoksa "—". Otomatik
    /// ölçeklemede (SDK PollerBehavior.Autoscaling) sayı sunucunun önerileriyle değişir.
    /// </summary>
    public static string Pollers(WorkerHeartbeat worker)
    {
        static string One(WorkerPollerInfo? p) => p is null ? "—" : p.CurrentPollers.ToString(CultureInfo.InvariantCulture);
        return worker.WorkflowPollerInfo is null && worker.WorkflowStickyPollerInfo is null && worker.ActivityPollerInfo is null
            ? "—"
            : $"{One(worker.WorkflowPollerInfo)} / {One(worker.WorkflowStickyPollerInfo)} / {One(worker.ActivityPollerInfo)}";
    }

    /// <summary>Poller'lardan biri otomatik ölçekleniyor mu (SDK PollerBehavior.Autoscaling).</summary>
    public static bool AutoscalingPollers(WorkerHeartbeat worker) =>
        worker.WorkflowPollerInfo?.IsAutoscaling == true || worker.WorkflowStickyPollerInfo?.IsAutoscaling == true
        || worker.ActivityPollerInfo?.IsAutoscaling == true;

    /// <summary>Slotlar dolu mu (boş slot kalmadı, en az bir slot kullanılıyor).</summary>
    public static bool Full(WorkerSlotsInfo? slots) => slots is { CurrentAvailableSlots: 0, CurrentUsedSlots: > 0 };
}
