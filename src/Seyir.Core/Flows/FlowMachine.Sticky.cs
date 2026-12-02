using Google.Protobuf.WellKnownTypes;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.History.V1;

namespace Seyir.Core.Flows;

/// <summary>
/// Sticky yürütme (Temporal: sticky task queue). Turn'ü tamamlayan worker kendi kuyruğunu bildirirse sonraki turn önce
/// oraya gider ve yalnızca son tamamlanan turn'den sonraki olayları taşır (worker run'ı önbelleğinde tutar). Worker
/// süresinde başlatmazsa turn ScheduleToStart zaman aşımıyla normal kuyruğa geçer; turn başarısız olursa, başka worker
/// alırsa ya da istemci sıfırlarsa sticky kapanır.
/// </summary>
public sealed partial class FlowMachine
{
    /// <summary>Sticky süre verilmemişse (Temporal SDK'larının varsayılanı).</summary>
    public static readonly TimeSpan DefaultStickyScheduleToStart = TimeSpan.FromSeconds(10);

    /// <summary>
    /// Sticky sürenin üst sınırı. Sticky backlog bellekte (Temporal'da kalıcı): düğüm çökerse içindeki turn bu süre dolana
    /// kadar bekler; sınır bu beklemeyi ve sticky query'nin bekleyişini kısa tutar.
    /// </summary>
    public static readonly TimeSpan MaxStickyScheduleToStart = TimeSpan.FromSeconds(30);

    /// <summary>Sticky açık mı (kapanmış run'da sticky yok; Temporal kapanışta temizler).</summary>
    public bool IsSticky => IsRunning && !string.IsNullOrEmpty(Info.StickyTaskQueue);

    /// <summary>Sticky kuyruğun adı (yoksa boş).</summary>
    public string StickyTaskQueue => Info.StickyTaskQueue;

    /// <summary>Sticky turn'ün başlaması için süre.</summary>
    public TimeSpan StickyScheduleToStart => Info.StickyScheduleToStart?.ToTimeSpan() ?? DefaultStickyScheduleToStart;

    /// <summary>
    /// Sticky'yi kapatır (Temporal: ResetStickyTaskQueue; worker gitti ya da sticky query cevapsız kaldı). Bekleyen sticky
    /// turn kendi zaman aşımıyla normal kuyruğa geçer; o arada sticky poller'a verilmez. Değişiklik olay ya da kayıt
    /// üretmez: yalnızca bellekteki makinede kalır ve sonraki yazıyla kalıcı olur (Temporal: Noop güncelleme; makine
    /// önbellekten düşerse sticky geri gelir, en kötü bir sticky denemesi daha olur).
    /// </summary>
    public FlowOpResult ResetSticky()
    {
        if (!HasTurns)
        {
            return FlowOpResult.Stale; // standalone activity ve schedule'ın turn'ü yok: workflow işlemleri onlara uygulanmaz
        }
        if (!IsRunning)
        {
            return FlowOpResult.Closed;
        }
        if (!IsSticky)
        {
            return FlowOpResult.Stale;
        }
        ClearSticky();
        return FlowOpResult.Ok;
    }

    private void SetSticky(string? queue, TimeSpan scheduleToStart)
    {
        if (string.IsNullOrEmpty(queue) || queue == Info.TaskQueue || queue.StartsWith(ReservedTaskQueuePrefix, StringComparison.Ordinal)
            || System.Text.Encoding.UTF8.GetByteCount(queue) > _limits.MaxIdBytes)
        {
            ClearSticky();
            return;
        }
        Info.StickyTaskQueue = queue;
        var timeout = scheduleToStart <= TimeSpan.Zero ? DefaultStickyScheduleToStart
            : scheduleToStart > MaxStickyScheduleToStart ? MaxStickyScheduleToStart : scheduleToStart;
        Info.StickyScheduleToStart = Duration.FromTimeSpan(timeout);
    }

    private void ClearSticky()
    {
        Info.StickyTaskQueue = "";
        Info.StickyScheduleToStart = null;
    }

    /// <summary>
    /// Sticky turn süresinde başlamadı (Temporal: AddWorkflowTaskScheduleToStartTimeoutEvent): WorkflowTaskTimedOut
    /// (ScheduleToStart) yazılır, sticky kapanır ve turn normal kuyrukta, deneme sayılmadan yeniden zamanlanır.
    /// </summary>
    private FlowOpResult TimeOutStickyTurn(TurnTimeout timeout, DateTimeOffset now)
    {
        var turn = Info.Turn;
        if (!IsRunning || turn is null || turn.ScheduledEventId != timeout.ScheduledEventId || turn.StartedEventId != 0 || !turn.Sticky
            || turn.RetryAt is not null)
        {
            return FlowOpResult.Stale;
        }
        var timedOut = NewEvent(EventType.WorkflowTaskTimedOut, now);
        timedOut.WorkflowTaskTimedOutEventAttributes = new WorkflowTaskTimedOutEventAttributes
        {
            ScheduledEventId = turn.ScheduledEventId,
            TimeoutType = TimeoutType.ScheduleToStart,
        };
        Append(timedOut);
        RescheduleAfterFailure(turn, now, countAttempt: false);
        return FlowOpResult.Ok;
    }
}
