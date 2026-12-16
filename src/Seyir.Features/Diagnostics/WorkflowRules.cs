using System.Globalization;
using Seyir.Protocol.Admin;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.History.V1;
using Temporalio.Api.Workflow.V1;
using Temporalio.Api.WorkflowService.V1;

namespace Seyir.Features.Diagnostics;

/// <summary>Workflow teşhisinin task queue'ya bakılması gereken yeri: bekleyen iş bir süredir alınmadı.</summary>
public sealed record TaskQueueCheck(string TaskQueue, TaskKind Kind, string Waiting, TimeSpan For, string? ActivityId);

/// <summary>
/// Tek bir çalışan workflow'un teşhis kuralları ("neden takıldı?"): ayrıntıdan (<c>DescribeWorkflowExecution</c>) ve son
/// olaylardan (en yeni başta) bulgular ve task queue teşhisi gereken yerler. Saf fonksiyon; eşikler sabit.
/// </summary>
public static class WorkflowRules
{
    /// <summary>Bekleyen bir işin "alınmadı" sayılması için süre (normalde milisaniyeler içinde alınır).</summary>
    public static readonly TimeSpan NotPicked = TimeSpan.FromSeconds(10);

    /// <summary>Activity'nin "yeniden deneniyor" bulgusu bu denemeden sonra.</summary>
    public const int RetryingAttempt = 3;

    /// <summary>Bu denemeden sonra yeniden deneme kritik sayılır.</summary>
    public const int RetryStormAttempt = 10;

    /// <summary>Temporal'ın geçmiş uyarı ve sınırları (olay sayısı ve bayt; sınır 51 200 olay / 50 MB).</summary>
    public const long HistoryWarnEvents = 10_240;
    public const long HistoryCriticalEvents = 40_960;
    public const long HistoryWarnBytes = 10L * 1024 * 1024;
    public const long HistoryCriticalBytes = 40L * 1024 * 1024;

    /// <summary>Workflow bir Hold kuralıyla durduruluyor.</summary>
    public static Finding Held(Protocol.Persistence.WorkflowRule rule)
    {
        ArgumentNullException.ThrowIfNull(rule);
        return Make("workflow.held", FindingSeverity.Warning, "Workflow",
            "Workflow bir kuralla durduruldu",
            $"\"{rule.Id}\" kuralı bu workflow'un işlerini durduruyor: workflow ve activity görevleri worker'lara verilmez, timer ve yeniden "
            + "denemeler bekler; update ve query reddedilir. Signal'lar geçmişe yazılır, kural kalkınca işlenir."
            + (rule.Reason.Length > 0 ? $" Neden: {rule.Reason.TrimEnd('.')}." : ""),
            "Kural kalkınca ya da süresi dolunca workflow kaldığı yerden devam eder. Workflow'u sonlandırmak (terminate) ya da iptal "
            + "etmek kuralı deler.",
            evidence: [("kural", rule.Id, ""), ("sorgu", rule.Query, "")]);
    }

    /// <summary>Workflow duraklatıldı (Temporal: PauseWorkflowExecution).</summary>
    public static Finding Paused(WorkflowExecutionPauseInfo? pause)
    {
        string who = pause is { Identity.Length: > 0 } ? $" ({pause.Identity})" : "";
        return Make("workflow.paused", FindingSeverity.Warning, "Workflow",
            "Workflow duraklatıldı",
            $"Workflow elle duraklatıldı{who}: yeni workflow task açılmaz, workflow ve activity görevleri worker'lara verilmez; update ve "
            + "query reddedilir. Signal, timer ve activity sonuçları geçmişe yazılır, duraklatma kalkınca işlenir."
            + (pause is { Reason.Length: > 0 } ? $" Neden: {pause.Reason.TrimEnd('.')}." : ""),
            "Duraklatmayı kaldırın (Unpause); workflow kaldığı yerden devam eder. Sonlandırma ve run zaman aşımı duraklatılmış "
            + "workflow'da da işler.",
            evidence: pause?.PausedTime is { } at
                ? [("duraklatıldı", at.ToDateTimeOffset().ToString("u", CultureInfo.InvariantCulture), "")]
                : []);
    }

    public static (IReadOnlyList<Finding> Findings, IReadOnlyList<TaskQueueCheck> Checks) Evaluate(DescribeWorkflowExecutionResponse d,
        IReadOnlyList<HistoryEvent> recentNewestFirst, DateTimeOffset now)
    {
        ArgumentNullException.ThrowIfNull(d);
        ArgumentNullException.ThrowIfNull(recentNewestFirst);
        var findings = new List<Finding>();
        var checks = new List<TaskQueueCheck>();
        var info = d.WorkflowExecutionInfo;
        if (info?.Status == WorkflowExecutionStatus.Paused)
        {
            // İşler bilerek verilmiyor: "alınmadı" teşhisleri yanıltır.
            findings.Add(Paused(d.WorkflowExtendedInfo?.PauseInfo));
            return (findings, checks);
        }
        if (info is null || info.Status != WorkflowExecutionStatus.Running)
        {
            return (findings, checks);
        }
        string taskQueue = info.TaskQueue;

        // ---------------------------------------------------------------- workflow task
        if (d.PendingWorkflowTask is { } task)
        {
            var failed = recentNewestFirst.FirstOrDefault(e => e.EventType is EventType.WorkflowTaskFailed or EventType.WorkflowTaskCompleted
                or EventType.WorkflowTaskTimedOut);
            if (task.Attempt > 1)
            {
                findings.Add(TaskFailing(task, failed));
            }
            // Yeniden denenen workflow task'ı sunucu tarafında bekletilir (1, 2, 4 … sn); bu bekleme "worker almıyor" değildir ve
            // bitiş anı dışarı verilmez: yalnızca ilk deneme denetlenir (yeniden denemeyi yukarıdaki bulgu açıklar).
            if (task.Attempt <= 1 && task.State == PendingWorkflowTaskState.Scheduled && task.ScheduledTime is { } scheduled
                && now - scheduled.ToDateTimeOffset() > NotPicked)
            {
                checks.Add(new TaskQueueCheck(taskQueue, TaskKind.Workflow, "workflow task'ı", now - scheduled.ToDateTimeOffset(), null));
            }
        }

        // ---------------------------------------------------------------- activity'ler
        var activityQueues = recentNewestFirst.Where(e => e.EventType == EventType.ActivityTaskScheduled)
            .GroupBy(e => e.ActivityTaskScheduledEventAttributes.ActivityId)
            .ToDictionary(g => g.Key, g => g.First().ActivityTaskScheduledEventAttributes.TaskQueue?.Name ?? taskQueue);
        foreach (var a in d.PendingActivities)
        {
            string queue = activityQueues.GetValueOrDefault(a.ActivityId) is { Length: > 0 } q ? q : taskQueue;
            if (a.Attempt >= RetryingAttempt && a.LastFailure is { } failure)
            {
                findings.Add(Retrying(a, failure));
            }
            // Kuyrukta bekleyen deneme bir worker'a verilmedi: ilk denemede zamanlandığından, sonrakilerde sıradaki denemenin
            // zamanından beri (o zaman geçmişse; henüz gelmediyse bekleme yeniden deneme aralığıdır).
            if (a.State == PendingActivityState.Scheduled
                && (a.Attempt <= 1 ? a.ScheduledTime : a.NextAttemptScheduleTime) is { } due && now - due.ToDateTimeOffset() > NotPicked)
            {
                checks.Add(new TaskQueueCheck(queue, TaskKind.Activity,
                    a.Attempt <= 1 ? $"{a.ActivityType?.Name} activity'si" : $"{a.ActivityType?.Name} activity'sinin {a.Attempt}. denemesi",
                    now - due.ToDateTimeOffset(), a.ActivityId));
            }
            if (a.State == PendingActivityState.Started && a.LastHeartbeatTime is { } beat && a.Attempt >= 1
                && d.PendingActivities.Count > 0 && now - beat.ToDateTimeOffset() > TimeSpan.FromMinutes(5))
            {
                findings.Add(Make("workflow.activity_heartbeat_old", FindingSeverity.Info, "Activity",
                    $"{a.ActivityType?.Name} uzun süredir heartbeat göndermiyor",
                    $"Activity çalışıyor ama son heartbeat {Ago(now - beat.ToDateTimeOffset())} önceydi.",
                    "Activity uzun sürüyorsa düzenli heartbeat gönderip heartbeat zaman aşımı tanımlayın; böylece takılan worker hızla fark edilir ve iş başka worker'a geçer.",
                    activityId: a.ActivityId, evidence: [("son heartbeat", Ago(now - beat.ToDateTimeOffset()), "> 5 dk")]));
            }
        }

        // ---------------------------------------------------------------- Nexus işlemleri
        foreach (var o in d.PendingNexusOperations)
        {
            if (o.State == PendingNexusOperationState.Blocked || (o.Attempt >= RetryingAttempt && o.LastAttemptFailure is not null))
            {
                findings.Add(NexusFailing(o));
            }
        }

        // ---------------------------------------------------------------- iptal isteği
        if (d.WorkflowExtendedInfo?.CancelRequested == true)
        {
            var requested = recentNewestFirst.FirstOrDefault(e => e.EventType == EventType.WorkflowExecutionCancelRequested);
            var since = requested?.EventTime is { } t ? now - t.ToDateTimeOffset() : (TimeSpan?)null;
            bool stale = since > TimeSpan.FromMinutes(1);
            findings.Add(Make("workflow.cancel_requested", stale ? FindingSeverity.Warning : FindingSeverity.Info, "Workflow",
                "İptal istendi, workflow hâlâ çalışıyor",
                since is { } s ? $"İptal {Ago(s)} önce istendi." : "İptal istendi.",
                "İptal, workflow koduna bir istisna/iptal belirteci olarak iletilir; kod bunu yakalayıp yutuyorsa ya da temizlik uzun sürüyorsa workflow kapanmaz. "
                + "Kodun iptali işlediğinden emin olun; hemen durdurmak gerekiyorsa sonlandırın (terminate).",
                eventId: requested?.EventId ?? 0, evidence: since is { } e ? [("istenmesinden beri", Ago(e), stale ? "> 1 dk" : "")] : []));
        }

        // ---------------------------------------------------------------- bekleme (hiçbir iş yok)
        bool idle = d.PendingWorkflowTask is null && d.PendingActivities.Count == 0 && d.PendingChildren.Count == 0 && d.PendingNexusOperations.Count == 0;
        if (idle)
        {
            var timers = OpenTimers(recentNewestFirst);
            if (timers.Count > 0)
            {
                var next = timers.MinBy(t => t.FireAt)!;
                findings.Add(Make("workflow.waiting_timer", FindingSeverity.Info, "Workflow",
                    "Bir timer bekleniyor",
                    timers.Count == 1
                        ? $"Workflow \"{next.Id}\" timer'ını bekliyor; {Until(next.FireAt - now)} dolacak."
                        : $"Workflow {timers.Count} timer bekliyor; ilki (\"{next.Id}\") {Until(next.FireAt - now)} dolacak.",
                    "Bu beklenen bir durumsa bir şey yapmanız gerekmez. Bekleme gereksiz uzunsa workflow'a signal göndererek ya da kodu değiştirip reset ile ilerletebilirsiniz.",
                    eventId: next.EventId, evidence: [("timer", next.Id, ""), ("dolma anı", next.FireAt.UtcDateTime.ToString("yyyy-MM-dd HH:mm:ss'Z'", CultureInfo.InvariantCulture), "")]));
            }
            else
            {
                findings.Add(WaitingExternal(recentNewestFirst, now));
            }
        }
        else if (d.PendingWorkflowTask is null && d.PendingActivities.Count == 0 && d.PendingChildren.Count > 0)
        {
            findings.Add(Make("workflow.waiting_children", FindingSeverity.Info, "Workflow",
                "Child workflow'lar bekleniyor",
                $"{d.PendingChildren.Count} child workflow sürüyor: {string.Join(", ", d.PendingChildren.Take(3).Select(c => c.WorkflowId))}{(d.PendingChildren.Count > 3 ? "…" : "")}.",
                "Takılan bir child varsa onun sayfasından teşhis edin.",
                evidence: [("child", d.PendingChildren.Count.ToString(CultureInfo.InvariantCulture), "")]));
        }
        else if (d.PendingWorkflowTask is null && d.PendingActivities.Count == 0 && d.PendingNexusOperations.Count > 0)
        {
            findings.Add(Make("workflow.waiting_nexus", FindingSeverity.Info, "Workflow",
                "Nexus işlemleri bekleniyor",
                $"{d.PendingNexusOperations.Count} işlem sürüyor: {string.Join(", ", d.PendingNexusOperations.Take(3).Select(o => $"{o.Service}/{o.Operation}"))}{(d.PendingNexusOperations.Count > 3 ? "…" : "")}.",
                "Başlamış (Started) bir işlemin sonucunu hedef namespace'teki workflow belirler: işlemin başlama olayındaki linkten ona bakın.",
                evidence: [("işlem", d.PendingNexusOperations.Count.ToString(CultureInfo.InvariantCulture), "")]));
        }

        // ---------------------------------------------------------------- geçmiş boyutu ve süre sonu
        long events = info.HistoryLength;
        long bytes = info.HistorySizeBytes;
        if (events >= HistoryWarnEvents || bytes >= HistoryWarnBytes)
        {
            bool critical = events >= HistoryCriticalEvents || bytes >= HistoryCriticalBytes;
            findings.Add(Make("workflow.history_large", critical ? FindingSeverity.Critical : FindingSeverity.Warning, "Workflow",
                "Geçmiş çok büyüdü",
                $"Geçmiş {events} olay, {Megabytes(bytes)}. Temporal'ın sınırı 51 200 olay / 50 MB'dir; sınırda workflow sonlandırılır. Büyük geçmiş her worker önbellek ıskasında baştan oynatılır, yavaşlatır.",
                "Uzun yaşayan workflow'larda belirli aralıklarla continue-as-new kullanın; büyük payload'ları workflow'a değil dış depolamaya koyup referans geçin.",
                evidence: [("olay", events.ToString(CultureInfo.InvariantCulture), $">= {HistoryWarnEvents}"), ("boyut", Megabytes(bytes), $">= {Megabytes(HistoryWarnBytes)}")]));
        }
        if (d.WorkflowExtendedInfo?.RunExpirationTime is { } expires && expires.ToDateTimeOffset() - now is { } left && left > TimeSpan.Zero && left < TimeSpan.FromMinutes(10))
        {
            findings.Add(Make("workflow.run_expiring", FindingSeverity.Warning, "Workflow",
                "Run zaman aşımı yaklaşıyor",
                $"Run zaman aşımına {Until(left)} kalacak; o anda workflow zaman aşımıyla kapanır.",
                "Bekleniyorsa sorun yok; değilse run zaman aşımını (WorkflowRunTimeout) uzatın ya da kullanmayın.",
                evidence: [("kalan", Until(left), "< 10 dk")]));
        }
        return ([.. findings.OrderByDescending(f => f.Severity)], checks);
    }

    /// <summary>
    /// Hiçbir iş yokken (workflow task, activity, child, Nexus, açık timer) workflow kendiliğinden ilerleyemez: kodu bir koşulu
    /// bekliyordur (Python <c>workflow.wait_condition</c>, .NET <c>Workflow.WaitConditionAsync</c>…) ve onu ancak dışarıdan
    /// gelen bir signal, update ya da iptal isteği uyandırır. Sunucu kodun neyi beklediğini bilmez; bunu yalnızca worker söyleyebilir
    /// (arayüz yığın izini ve tanımları sorar). Kesinlik geçmişin tamamına bakılabilmesine bağlıdır: son olaylar penceresinden
    /// eski, hâlâ açık bir timer görülemez.
    /// </summary>
    private static Finding WaitingExternal(IReadOnlyList<HistoryEvent> newestFirst, DateTimeOffset now)
    {
        var last = newestFirst.Count > 0 ? newestFirst[0] : null;
        var quiet = last?.EventTime is { } lt ? now - lt.ToDateTimeOffset() : (TimeSpan?)null;
        bool whole = newestFirst.Count > 0 && newestFirst[^1].EventId == 1; // geçmişin başı da pencerede
        // Son workflow task'ı komut vermeden bitti: workflow son çalıştığında yeni bir iş istemeden beklemeye geçti.
        bool noCommands = last?.EventType == EventType.WorkflowTaskCompleted;
        var evidence = new List<(string, string, string)>();
        if (quiet is { } q)
        {
            evidence.Add(("son olaydan beri", Ago(q), ""));
        }
        if (noCommands)
        {
            evidence.Add(("son workflow task", "komutsuz bitti", ""));
        }
        string quietText = quiet is { } s ? $"; son olay {Ago(s)} önce" : "";
        const string recommendation = "Beklenen signal'ı ya da update'i gönderin; workflow'un kabul ettiği adlar Sorgu sekmesindedir. Beklenmeyen bir "
            + "durumsa kodda beklenen koşula ve signal'ın gönderilip gönderilmediğine (geçmişte \"Signal alındı\" olayları) bakın.";
        return whole
            ? Make("workflow.waiting_external", FindingSeverity.Info, "Workflow",
                "Workflow bir signal ya da update bekliyor",
                $"Bekleyen activity, child, timer ya da workflow task yok{quietText}. Workflow kendiliğinden ilerleyemez: kodu bir koşulun "
                + "gerçekleşmesini bekliyor ve ancak dışarıdan gelecek bir signal, update ya da iptal isteğiyle devam eder.",
                recommendation,
                eventId: noCommands ? last!.EventId : 0, evidence: [.. evidence])
            : Make("workflow.waiting_external", FindingSeverity.Info, "Workflow",
                "Workflow büyük olasılıkla bir signal ya da update bekliyor",
                $"Bekleyen activity, child ya da workflow task yok ve son {newestFirst.Count} olayda açık timer görülmedi{quietText}. Daha eski, hâlâ açık "
                + "bir timer yoksa workflow kodu bir koşulu bekliyor ve ancak dışarıdan gelecek bir signal, update ya da iptal isteğiyle devam eder.",
                recommendation,
                eventId: noCommands ? last!.EventId : 0, evidence: [.. evidence]);
    }

    /// <summary>Task queue'da bir sorun görülmediği halde bekleyen iş alınmadıysa genel bulgu.</summary>
    public static Finding NotPickedUp(TaskQueueCheck check) => Make(check.Kind == TaskKind.Workflow ? "workflow.task_not_picked" : "workflow.activity_not_picked",
        FindingSeverity.Warning, check.Kind == TaskKind.Workflow ? "Workflow task" : "Activity",
        $"{Capital(check.Waiting)} {Ago(check.For)}'dir alınmadı",
        $"İş \"{check.TaskQueue}\" task queue'sunda bekliyor; task queue teşhisi belirgin bir neden bulmadı.",
        "Worker'ın bu task queue'yu dinlediğini ve ilgili workflow/activity tipini kaydettiğini kontrol edin; birkaç saniye içinde alınırsa geçici bir gecikmedir.",
        taskQueue: check.TaskQueue, activityId: check.ActivityId, evidence: [("bekleme", Ago(check.For), $"> {Ago(NotPicked)}")]);

    private static Finding TaskFailing(PendingWorkflowTaskInfo task, HistoryEvent? last)
    {
        var failed = last?.EventType == EventType.WorkflowTaskFailed ? last.WorkflowTaskFailedEventAttributes : null;
        bool nondeterminism = failed?.Cause == WorkflowTaskFailedCause.NonDeterministicError
            || (failed?.Failure?.Message?.Contains("nondetermin", StringComparison.OrdinalIgnoreCase) ?? false);
        string message = failed?.Failure?.Message is { Length: > 0 } m ? m : "";
        bool timedOut = last?.EventType == EventType.WorkflowTaskTimedOut;
        string title = nondeterminism ? "Nondeterminism: workflow kodu geçmişle uyuşmuyor"
            : timedOut ? "Workflow task zaman aşımına uğruyor"
            : "Workflow task başarısız oluyor";
        string detail = nondeterminism
            ? $"Workflow task {task.Attempt}. denemede. Worker geçmişi yeniden oynatırken kodun ürettiği komutlar geçmişteki olaylarla uyuşmadı{(message.Length > 0 ? $": {message}" : ".")}"
            : timedOut
                ? $"Workflow task {task.Attempt}. denemede; worker workflow kodunu zamanında bitiremiyor ya da worker sonucu bildirmeden kapanıyor."
                : $"Workflow task {task.Attempt}. denemede; worker workflow kodunu çalıştırırken hata alıyor{(message.Length > 0 ? $": {message}" : ".")}";
        string recommendation = nondeterminism
            ? "Çalışan workflow'ların kodunu değiştirdiyseniz değişikliği sürümleyin (ör. Workflow.Patched) ya da eski kodu geri alın. Kodda rastgelelik, saat, ağ çağrısı gibi deterministik olmayan şeyler varsa activity'ye taşıyın. Düzelttikten sonra workflow kendiliğinden devam eder; gerekirse son sağlam noktaya reset edin."
            : timedOut
                ? "Workflow kodunda uzun süren ya da bloklayan iş (senkron I/O, Thread.Sleep) varsa activity'ye taşıyın; worker'ın kaynaklarını ve workflow task zaman aşımını kontrol edin."
                : "Hatanın yığın izi geçmişteki WorkflowTaskFailed olayındadır; workflow kodundaki hatayı düzeltip worker'ı yeniden başlatın. Workflow task'ları kod düzelene kadar yeniden denenir.";
        var evidence = new List<(string, string, string)> { ("deneme", task.Attempt.ToString(CultureInfo.InvariantCulture), "> 1") };
        if (failed is not null)
        {
            evidence.Add(("neden", failed.Cause.ToString(), ""));
        }
        return Make(nondeterminism ? "workflow.nondeterminism" : timedOut ? "workflow.task_timing_out" : "workflow.task_failing",
            FindingSeverity.Critical, "Workflow task", title, detail, recommendation, eventId: last?.EventId ?? 0, evidence: [.. evidence]);
    }

    private static Finding Retrying(PendingActivityInfo a, Temporalio.Api.Failure.V1.Failure failure)
    {
        bool storm = a.Attempt >= RetryStormAttempt;
        string type = failure.ApplicationFailureInfo?.Type is { Length: > 0 } t ? t : failure.FailureInfoCase.ToString();
        string limit = a.MaximumAttempts > 0 ? $" / {a.MaximumAttempts}" : " (sınırsız)";
        var next = a.NextAttemptScheduleTime?.ToDateTimeOffset();
        return Make("workflow.activity_retrying", storm ? FindingSeverity.Critical : FindingSeverity.Warning, "Activity",
            $"{a.ActivityType?.Name} {a.Attempt}. kez deneniyor",
            $"Son deneme hata verdi ([{type}] {failure.Message}). Deneme {a.Attempt}{limit}.",
            "Hata kalıcıysa (geçersiz girdi, eksik kayıt) yeniden denemek düzeltmez: hatayı nonRetryable işaretleyin ya da yeniden deneme politikasına MaximumAttempts / ScheduleToClose sınırı koyun. "
            + "Geçiciyse (dış servis kapalı) bağımlı servisi kontrol edin; düzelince activity kendiliğinden başarılı olur.",
            activityId: a.ActivityId,
            evidence: [("deneme", a.Attempt.ToString(CultureInfo.InvariantCulture), $">= {RetryingAttempt}"), ("hata tipi", type, ""),
                ("sonraki deneme", next is { } n ? n.UtcDateTime.ToString("HH:mm:ss'Z'", CultureInfo.InvariantCulture) : "—", "")]);
    }

    private static Finding NexusFailing(PendingNexusOperationInfo o)
    {
        bool blocked = o.State == PendingNexusOperationState.Blocked;
        string type = o.LastAttemptFailure?.NexusHandlerFailureInfo?.Type ?? "";
        string failure = o.LastAttemptFailure is { } last ? $"Son deneme hata verdi ([{type}] {last.Message}). " : "";
        return Make(blocked ? "workflow.nexus_blocked" : "workflow.nexus_retrying", blocked || o.Attempt >= RetryStormAttempt ? FindingSeverity.Critical : FindingSeverity.Warning,
            "Nexus",
            blocked ? $"{o.Service}/{o.Operation} çağrılamıyor: \"{o.Endpoint}\" endpoint'i art arda hata verdi" : $"{o.Service}/{o.Operation} {o.Attempt} kez denendi",
            failure + (blocked
                ? "Bu endpoint'e giden çağrılar geçici olarak durduruldu; yaklaşık dakikada bir deneme yapılır, başarılı olunca hepsi sürer."
                : "Geri çekilme 1 sn'den 1 saate kadar uzar."),
            type == "UPSTREAM_TIMEOUT"
                ? "Cevap gelmedi: endpoint'in hedef task queue'sunu dinleyen, bu Nexus servisini kaydetmiş bir worker olduğundan emin olun."
                : "Hedef namespace'teki worker'ın loglarına bakın. Hata kalıcıysa handler'ın yeniden denenmeyen bir hata dönmesi ya da işleme schedule-to-close süresi verilmesi gerekir.",
            eventId: o.ScheduledEventId,
            evidence: [("deneme", o.Attempt.ToString(CultureInfo.InvariantCulture), blocked ? "" : $">= {RetryingAttempt}"), ("hata tipi", type.Length > 0 ? type : "—", "")]);
    }

    private sealed record OpenTimer(string Id, DateTimeOffset FireAt, long EventId);

    /// <summary>Son olaylarda başlayıp dolmayan ya da iptal edilmeyen timer'lar.</summary>
    private static List<OpenTimer> OpenTimers(IReadOnlyList<HistoryEvent> newestFirst)
    {
        var closed = new HashSet<long>();
        var open = new List<OpenTimer>();
        foreach (var e in newestFirst)
        {
            switch (e.EventType)
            {
                case EventType.TimerFired:
                    closed.Add(e.TimerFiredEventAttributes.StartedEventId);
                    break;
                case EventType.TimerCanceled:
                    closed.Add(e.TimerCanceledEventAttributes.StartedEventId);
                    break;
                case EventType.TimerStarted when !closed.Contains(e.EventId) && e.EventTime is { } at:
                    var a = e.TimerStartedEventAttributes;
                    open.Add(new OpenTimer(a.TimerId, at.ToDateTimeOffset() + (a.StartToFireTimeout?.ToTimeSpan() ?? TimeSpan.Zero), e.EventId));
                    break;
            }
        }
        return open;
    }

    private static Finding Make(string code, FindingSeverity severity, string scope, string title, string detail, string recommendation,
        string taskQueue = "", string? activityId = null, long eventId = 0, (string Signal, string Value, string Threshold)[]? evidence = null)
    {
        var finding = new Finding
        {
            Code = code, Severity = severity, Scope = scope, Title = title, Detail = detail, Recommendation = recommendation,
            TaskQueue = taskQueue, ActivityId = activityId ?? "", EventId = eventId,
        };
        finding.Evidence.AddRange((evidence ?? []).Select(e => new Evidence { Signal = e.Signal, Value = e.Value, Threshold = e.Threshold }));
        return finding;
    }

    private static string Capital(string text) => text.Length == 0 ? text : char.ToUpperInvariant(text[0]) + text[1..];

    /// <summary>Süre metni ("45 sn", "3 dk", "2 sa 5 dk", "4 gün").</summary>
    public static string Ago(TimeSpan d)
    {
        d = d.Duration();
        return d switch
        {
            { TotalMinutes: < 1 } => I($"{(int)d.TotalSeconds} sn"),
            { TotalHours: < 1 } => I($"{(int)d.TotalMinutes} dk"),
            { TotalDays: < 1 } => d.Minutes == 0 ? I($"{(int)d.TotalHours} sa") : I($"{(int)d.TotalHours} sa {d.Minutes} dk"),
            _ => d.Hours == 0 ? I($"{(int)d.TotalDays} gün") : I($"{(int)d.TotalDays} gün {d.Hours} sa"),
        };
    }

    private static string Until(TimeSpan d) => d <= TimeSpan.Zero ? "şimdi" : $"{Ago(d)} sonra";

    private static string Megabytes(long bytes) => I($"{bytes / (1024.0 * 1024):0.#} MB");

    private static string I(FormattableString text) => text.ToString(CultureInfo.InvariantCulture);
}
