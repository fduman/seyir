using Google.Protobuf.WellKnownTypes;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Activity.V1;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.History.V1;
using Temporalio.Api.TaskQueue.V1;
using Temporalio.Api.Workflow.V1;

namespace Seyir.Core.Flows;

/// <summary>Operatör komutunun hedeflediği step'ler (Temporal: activity id, activity type ya da hepsi).</summary>
public readonly record struct StepSelector(string? ActivityId = null, string? ActivityType = null, bool All = false)
{
    internal bool Matches(StepInfo step) =>
        All
        || (!string.IsNullOrEmpty(ActivityId) && step.ActivityId == ActivityId)
        || (!string.IsNullOrEmpty(ActivityType) && step.Scheduled.ActivityType?.Name == ActivityType);

    public bool IsEmpty => !All && string.IsNullOrEmpty(ActivityId) && string.IsNullOrEmpty(ActivityType);
}

/// <summary>Heartbeat yanıtına taşınan durum (Temporal: cancel_requested, activity_paused, activity_reset).</summary>
public readonly record struct StepHeartbeatSignal(bool CancelRequested, bool Paused, bool Reset);

/// <summary>
/// Activity operatör komutları (Temporal: PauseActivity, UnpauseActivity, ResetActivity, UpdateActivityOptions). Hiçbiri
/// journal'a olay yazmaz: yalnızca step kaydını ve işlerini değiştirir. Çalışan denemeye dokunulmaz (görev jetonu
/// denemeye bağlı): duraklatma ve sıfırlama heartbeat yanıtıyla runner'a bildirilir, deneme sayısı ve heartbeat ayrıntısı
/// deneme bitince sıfırlanır.
/// </summary>
public sealed partial class FlowMachine
{
    /// <summary>
    /// Step'leri duraklatır. Başlamamış deneme dağıtılmaz (lane'deki görev bayatlar); çalışan deneme sürer, runner'a
    /// heartbeat'te bildirilir, başarısız olursa sonraki deneme duraklatma kalkana kadar bekler. ScheduleToClose sürer.
    /// Zaten duraklatılmış step'e işlemsizdir.
    /// </summary>
    public FlowOpResult PauseSteps(StepSelector selector, string identity, string reason, DateTimeOffset now)
    {
        if (IsRunning && !TextWithinLimits(reason, identity))
        {
            return FlowOpResult.Invalid;
        }
        if (!TrySelectSteps(selector, out var steps, out var rejection))
        {
            return rejection;
        }
        foreach (var step in steps.Where(s => !s.Paused))
        {
            step.Paused = true;
            step.PauseInfo = new PendingActivityInfo.Types.PauseInfo
            {
                PauseTime = Timestamp.FromDateTimeOffset(now),
                Manual = new PendingActivityInfo.Types.PauseInfo.Types.Manual { Identity = identity, Reason = reason },
            };
            Pending.UpsertSteps.Add(step.ScheduledEventId);
        }
        RefreshPauseInfoAttribute();
        UpdateWaitReasons(now);
        return FlowOpResult.Ok;
    }

    /// <summary>
    /// Duraklatmayı kaldırır. Bekleyen deneme (jitter kadar rastgele gecikmeyle) hemen dağıtılır; geri çekilmedeki deneme
    /// kendi zamanında. <paramref name="resetAttempts"/>: deneme sayısı 1'e döner; <paramref name="resetHeartbeat"/>:
    /// heartbeat ayrıntısı temizlenir (çalışan denemede ikisi de deneme bitince).
    /// </summary>
    public FlowOpResult UnpauseSteps(StepSelector selector, bool resetAttempts, bool resetHeartbeat, TimeSpan jitter, DateTimeOffset now)
    {
        if (!TrySelectSteps(selector, out var steps, out var rejection))
        {
            return rejection;
        }
        foreach (var step in steps.Where(s => s.Paused))
        {
            step.Paused = false;
            step.PauseInfo = null;
            Pending.UpsertSteps.Add(step.ScheduledEventId);
            if (step.StartedTime is not null)
            {
                step.ResetAttemptRequested |= resetAttempts;
                step.ResetHeartbeatRequested |= resetHeartbeat;
                continue;
            }
            if (resetHeartbeat)
            {
                step.HeartbeatDetails = null;
            }
            if (resetAttempts)
            {
                step.Attempt = 1; // geri çekilmenin alarmı ve lane'deki görev bayatlar: yeniden dağıtılır
                step.HeldAttempts = 0;
            }
            if (resetAttempts || step.RetryAt is null)
            {
                RedispatchStep(step, now, Jitter(jitter));
            }
        }
        RefreshPauseInfoAttribute();
        UpdateWaitReasons(now);
        return FlowOpResult.Ok;
    }

    /// <summary>
    /// Step'leri sıfırlar: deneme sayısı 1'e döner ve (keepPaused değilse duraklatma kalkar) bekleyen deneme hemen
    /// dağıtılır. Çalışan denemeye heartbeat'te activity_reset bildirilir; deneme başarısız biterse sayaç o an sıfırlanır.
    /// <paramref name="restoreOriginal"/>: seçenekler zamanlamadaki hâline döner.
    /// </summary>
    public FlowOpResult ResetSteps(StepSelector selector, bool resetHeartbeat, bool keepPaused, TimeSpan jitter, bool restoreOriginal,
        DateTimeOffset now)
    {
        if (!TrySelectSteps(selector, out var steps, out var rejection))
        {
            return rejection;
        }
        foreach (var step in steps)
        {
            if (restoreOriginal)
            {
                RestoreOriginalOptions(step, now);
            }
            if (!keepPaused)
            {
                step.Paused = false;
                step.PauseInfo = null;
            }
            Pending.UpsertSteps.Add(step.ScheduledEventId);
            if (step.StartedTime is not null)
            {
                step.ResetRequested = true;
                step.ResetAttemptRequested = true;
                step.ResetHeartbeatRequested |= resetHeartbeat;
                continue;
            }
            if (resetHeartbeat)
            {
                step.HeartbeatDetails = null;
            }
            bool delayed = InStartDelay(step);
            step.Attempt = 1;
            step.HeldAttempts = 0;
            if (!step.Paused)
            {
                // Başlangıç gecikmesindeki standalone activity gecikmenin sonunu bekler.
                var delay = Jitter(jitter);
                if (delayed && Positive(step.StartDelay) is { } start && step.ScheduledTime.ToDateTimeOffset() + start - now is var left && left > delay)
                {
                    delay = left;
                }
                RedispatchStep(step, now, delay);
            }
            else if (step.RetryAt is not null)
            {
                LeaveBackoff(step); // eski denemenin alarmı bayatladı: duraklatma kalkınca dağıtılır
            }
        }
        RefreshPauseInfoAttribute();
        UpdateWaitReasons(now);
        return FlowOpResult.Ok;
    }

    /// <summary>
    /// Step seçeneklerini değiştirir (Temporal: UpdateActivityOptions; maskedeki yollar). Değişiklik sonraki dağıtımlara ve
    /// süren zaman aşımlarına uygulanır. Dönen seçenekler: son eşleşen step'in güncel hâli.
    /// </summary>
    public FlowOpResult UpdateStepOptions(StepSelector selector, ActivityOptions? options, IReadOnlyList<string> mask, bool restoreOriginal,
        DateTimeOffset now, out ActivityOptions? updated)
    {
        updated = null;
        if (!TrySelectSteps(selector, out var steps, out var rejection))
        {
            return rejection;
        }
        options ??= new ActivityOptions();
        if (!restoreOriginal && (mask.Count == 0 || mask.Any(p => !IsKnownOptionPath(p))))
        {
            return FlowOpResult.Invalid;
        }
        // Önceliğin tek alanını değiştiren yol öncelik ister (Temporal: "Priority is not provided").
        if (!restoreOriginal && options.Priority is null && mask.Any(p => NormalizePath(p).StartsWith("priority.", StringComparison.Ordinal)))
        {
            return FlowOpResult.Invalid;
        }
        // start_delay yalnızca standalone activity'de (Temporal).
        bool startDelay = !restoreOriginal && mask.Any(p => NormalizePath(p) == "startdelay");
        if (startDelay && (!IsStandaloneActivity || IsNegative(options.StartDelay) || IsTooLong(options.StartDelay)))
        {
            return FlowOpResult.Invalid;
        }
        // Önce hepsi doğrulanır: geçersiz istek hiçbir step'i değiştirmesin.
        var nexts = new List<(StepInfo Step, ActivityTaskScheduledEventAttributes? Next)>();
        foreach (var step in steps)
        {
            if (restoreOriginal)
            {
                nexts.Add((step, null));
                continue;
            }
            var next = step.Scheduled.Clone();
            foreach (var path in mask)
            {
                ApplyOptionPath(next, options, NormalizePath(path));
            }
            if ((Positive(next.StartToCloseTimeout) is null && Positive(next.ScheduleToCloseTimeout) is null)
                || string.IsNullOrEmpty(next.TaskQueue?.Name) || !Lanes.LanePartitions.IsValidName(next.TaskQueue.Name)
                || InvalidRetryPolicy(next.RetryPolicy) is not null
                || IsOutOfRange(next.ScheduleToCloseTimeout) || IsOutOfRange(next.ScheduleToStartTimeout)
                || IsOutOfRange(next.StartToCloseTimeout) || IsOutOfRange(next.HeartbeatTimeout))
            {
                return FlowOpResult.Invalid;
            }
            NormalizeStepTimeouts(next);
            nexts.Add((step, next));
        }
        foreach (var (step, next) in nexts)
        {
            if (next is null)
            {
                RestoreOriginalOptions(step, now);
            }
            else
            {
                var previous = step.Scheduled;
                // Yalnızca seçenekler saklanır: input ve header step kaydında (her heartbeat'te) yeniden yazılmasın.
                step.OriginalScheduled ??= WithoutPayloads(previous);
                step.Scheduled = next;
                MarkInputChanged(step.ScheduledEventId);
                RearmStepTimeouts(step, now);
                ApplyToWaitingAttempt(step, previous, now);
                if (startDelay)
                {
                    ApplyStartDelay(step, options.StartDelay, now);
                }
            }
            Pending.UpsertSteps.Add(step.ScheduledEventId);
            updated = OptionsOf(step);
        }
        UpdateWaitReasons(now);
        return FlowOpResult.Ok;
    }

    /// <summary>Step'in güncel seçenekleri, başlangıç gecikmesi dahil (standalone activity).</summary>
    public static ActivityOptions OptionsOf(StepInfo step)
    {
        ArgumentNullException.ThrowIfNull(step);
        var options = OptionsOf(step.Scheduled);
        options.StartDelay = step.StartDelay;
        return options;
    }

    /// <summary>
    /// Başlangıç gecikmesi değişti: ilk deneme henüz gecikmede bekliyorsa dağıtımı zamanlamadan itibaren yeni gecikmeye
    /// (geçmişse hemen) kaydırılır.
    /// </summary>
    private void ApplyStartDelay(StepInfo step, Duration? delay, DateTimeOffset now)
    {
        bool waiting = InStartDelay(step);
        step.StartDelay = Positive(delay) is null ? null : delay;
        var at = step.ScheduledTime.ToDateTimeOffset() + (Positive(delay) ?? TimeSpan.Zero);
        Info.ExecutionTime = Timestamp.FromDateTimeOffset(at);
        _catalogChanged = true;
        if (waiting)
        {
            AddStepRetryAlarm(step, at < now ? now : at);
        }
    }

    /// <summary>Step'in güncel seçenekleri (Temporal: PendingActivityInfo.activity_options).</summary>
    public static ActivityOptions OptionsOf(ActivityTaskScheduledEventAttributes a) => new()
    {
        TaskQueue = a.TaskQueue?.Clone(),
        ScheduleToCloseTimeout = a.ScheduleToCloseTimeout,
        ScheduleToStartTimeout = a.ScheduleToStartTimeout,
        StartToCloseTimeout = a.StartToCloseTimeout,
        HeartbeatTimeout = a.HeartbeatTimeout,
        RetryPolicy = a.RetryPolicy,
        Priority = a.Priority,
    };

    /// <summary>
    /// Zamanlamadaki normalleştirme (bkz. ScheduleStep): StartToClose ve ScheduleToStart yoksa ScheduleToClose'a eşitlenir
    /// ve onu aşamaz; heartbeat StartToClose'u aşamaz.
    /// </summary>
    private static void NormalizeStepTimeouts(ActivityTaskScheduledEventAttributes a)
    {
        var scheduleToClose = Positive(a.ScheduleToCloseTimeout);
        var startToClose = Positive(a.StartToCloseTimeout) ?? scheduleToClose;
        var scheduleToStart = Positive(a.ScheduleToStartTimeout) ?? scheduleToClose;
        if (scheduleToClose is { } total)
        {
            startToClose = startToClose is { } s && s < total ? s : total;
            scheduleToStart = scheduleToStart is { } q && q < total ? q : total;
        }
        var heartbeat = Positive(a.HeartbeatTimeout);
        if (heartbeat > startToClose)
        {
            heartbeat = startToClose;
        }
        a.ScheduleToCloseTimeout = ToDuration(scheduleToClose);
        a.StartToCloseTimeout = ToDuration(startToClose);
        a.ScheduleToStartTimeout = ToDuration(scheduleToStart);
        a.HeartbeatTimeout = ToDuration(heartbeat);
    }

    /// <summary>
    /// Bekleyen (başlamamış, duraklatılmamış) denemeye yeni seçenekler: task queue ya da öncelik değiştiyse yeniden
    /// dağıtılır (eski görev bayatlar); geri çekilmedeyken retry politikası değiştiyse yeni geri çekilme daha kısaysa
    /// deneme öne alınır.
    /// </summary>
    private void ApplyToWaitingAttempt(StepInfo step, ActivityTaskScheduledEventAttributes previous, DateTimeOffset now)
    {
        if (step.StartedTime is not null || step.Paused)
        {
            return;
        }
        if (step.RetryAt is { } retryAt)
        {
            if (InStartDelay(step))
            {
                return; // başlangıç gecikmesi geri çekilme değil: retry politikası onu kısaltmaz
            }
            if (!Equals(previous.RetryPolicy, step.Scheduled.RetryPolicy) && step.Scheduled.RetryPolicy is { } policy)
            {
                var at = now + RetryBackoff(policy, Math.Max(1, step.Attempt - 1));
                if (at < retryAt.ToDateTimeOffset())
                {
                    AddStepRetryAlarm(step, at);
                }
            }
            return;
        }
        // Öncelik değiştiyse de yeniden dağıtılır (Temporal: seçenek değişince görev yeniden üretilir); yeni kopya yeni
        // öncelikle sıraya girer.
        if (previous.TaskQueue?.Name != step.Scheduled.TaskQueue.Name || !Equals(previous.Priority, step.Scheduled.Priority))
        {
            DispatchStep(step, now); // deneme numarası aynı: eski görev başlatılırsa o da geçerli, ikincisi bayat çıkar
        }
    }

    private bool TrySelectSteps(StepSelector selector, out List<StepInfo> steps, out FlowOpResult rejection)
    {
        steps = [];
        rejection = FlowOpResult.Ok;
        if (!IsRunning)
        {
            rejection = FlowOpResult.Closed;
            return false;
        }
        if (selector.IsEmpty)
        {
            rejection = FlowOpResult.Invalid;
            return false;
        }
        steps = _steps.Values.Where(selector.Matches).OrderBy(s => s.ScheduledEventId).ToList();
        if (steps.Count == 0)
        {
            rejection = FlowOpResult.Stale; // eşleşen bekleyen activity yok
            return false;
        }
        return true;
    }

    /// <summary>Çalışan denemenin sonu (başarısızlık ya da zaman aşımı): bekleyen sıfırlama istekleri uygulanır.</summary>
    private static void ApplyPendingStepReset(StepInfo step)
    {
        if (step.ResetAttemptRequested)
        {
            step.Attempt = 1;
            step.HeldAttempts = 0;
        }
        if (step.ResetHeartbeatRequested)
        {
            step.HeartbeatDetails = null;
        }
        step.ResetRequested = false;
        step.ResetAttemptRequested = false;
        step.ResetHeartbeatRequested = false;
    }

    /// <summary>
    /// Biten denemeden sonra yeniden denenir mi, hangi numarayla ve ne kadar sonra (bekleyen sıfırlama uygulanır).
    /// Sıfırlanan workflow activity'sinin sayacı 1'e döner ve sonraki deneme 2 olur (Temporal: RetryActivity). Sıfırlanan
    /// standalone activity yeniden deneme hakkına ve geri çekilmeye bakılmadan 1. denemeyle baştan başlar (Temporal:
    /// TransitionResetAttemptFailedToScheduled); iptal istendiyse başlamaz.
    /// </summary>
    private RetryState RetryStateAfterAttempt(StepInfo step, Temporalio.Api.Failure.V1.Failure failure, DateTimeOffset now, out TimeSpan backoff, out int nextAttempt)
    {
        bool startOver = IsStandaloneActivity && step.ResetRequested && step.CancelRequestedEventId == 0;
        ApplyPendingStepReset(step);
        if (startOver)
        {
            nextAttempt = 1;
            backoff = TimeSpan.Zero;
            return RetryState.InProgress;
        }
        nextAttempt = step.Attempt + 1;
        return RetryStateFor(step, failure, now, out backoff);
    }

    /// <summary>İlk deneme başlangıç gecikmesinde mi (henüz hiç dağıtılmamış standalone activity).</summary>
    private static bool InStartDelay(StepInfo step) =>
        Positive(step.StartDelay) is not null && step.StartedTime is null && step.Attempt == 1 && step.LastFailure is null && step.RetryAt is not null;

    /// <summary>Başlamamış step'i yeniden dağıtır: gecikme varsa geri çekilme alarmıyla, yoksa hemen.</summary>
    private void RedispatchStep(StepInfo step, DateTimeOffset now, TimeSpan delay)
    {
        if (step.RetryAt is not null)
        {
            LeaveBackoff(step);
        }
        if (delay > TimeSpan.Zero)
        {
            _unstartedSteps--;
            _backoffSteps++;
            AddStepRetryAlarm(step, now + delay);
            return;
        }
        DispatchStep(step, now);
    }

    /// <summary>Geri çekilmenin bitişi ve alarmı; alarm o anı taşır, step'in sonraki RetryAt'i eskisini bayatlatır.</summary>
    private void AddStepRetryAlarm(StepInfo step, DateTimeOffset at)
    {
        var fireTime = Timestamp.FromDateTimeOffset(at);
        step.RetryAt = fireTime;
        Pending.UpsertSteps.Add(step.ScheduledEventId);
        AddAlarmTask(at, NewAlarmRecord(r => r.StepRetry = new StepRetry
        {
            ScheduledEventId = step.ScheduledEventId,
            Attempt = step.Attempt,
            FireTime = fireTime,
        }));
    }

    /// <summary>Geri çekilmedeki step lane'de bekleyen sayılır (sayaçlar).</summary>
    private void LeaveBackoff(StepInfo step)
    {
        step.RetryAt = null;
        _backoffSteps--;
        _unstartedSteps++;
    }

    /// <summary>
    /// Bekleyen denemeyi lane'e verir ve ScheduleToStart süresini kurar. Workflow duraklatılmışsa yalnızca süre kurulur
    /// (Temporal'da da işler); görev duraklatma kalkınca verilir (<see cref="AddStepDispatchTask"/>).
    /// </summary>
    private void DispatchStep(StepInfo step, DateTimeOffset now)
    {
        step.AttemptScheduledTime = Timestamp.FromDateTimeOffset(now);
        Pending.UpsertSteps.Add(step.ScheduledEventId);
        AddStepDispatchTask(step, now);
        if (Positive(step.Scheduled.ScheduleToStartTimeout) is { } toStart)
        {
            AddStepTimeout(step, TimeoutType.ScheduleToStart, now + toStart);
        }
    }

    private static ActivityTaskScheduledEventAttributes WithoutPayloads(ActivityTaskScheduledEventAttributes scheduled)
    {
        var (input, header) = (scheduled.Input, scheduled.Header);
        scheduled.Input = null;
        scheduled.Header = null;
        try
        {
            return scheduled.Clone();
        }
        finally
        {
            (scheduled.Input, scheduled.Header) = (input, header);
        }
    }

    private void RestoreOriginalOptions(StepInfo step, DateTimeOffset now)
    {
        if (step.OriginalScheduled is not { } original)
        {
            return;
        }
        var restored = original.Clone();
        restored.Input = step.Scheduled.Input;
        restored.Header = step.Scheduled.Header;
        step.Scheduled = restored;
        MarkInputChanged(step.ScheduledEventId);
        step.OriginalScheduled = null;
        RearmStepTimeouts(step, now);
    }

    /// <summary>
    /// Seçenekler değişti: süren zaman aşımları yeni son tarihlerine kurulur. Eski alarmlar ateşlendiğinde son tarihi güncel
    /// seçeneklerle yeniden hesaplar (<see cref="RecheckStepDeadline"/>), erken ateşlenen yeniden kurulur.
    /// </summary>
    private void RearmStepTimeouts(StepInfo step, DateTimeOffset now)
    {
        foreach (var type in new[] { TimeoutType.ScheduleToClose, TimeoutType.ScheduleToStart, TimeoutType.StartToClose })
        {
            if (StepDeadline(step, type) is { } deadline)
            {
                AddStepTimeout(step, type, deadline < now ? now : deadline, attempt: type == TimeoutType.ScheduleToClose ? 0 : null);
            }
        }
        if (step.StartedTime is not null && Positive(step.Scheduled.HeartbeatTimeout) is { } heartbeat)
        {
            var last = (step.LastHeartbeatTime ?? step.StartedTime).ToDateTimeOffset();
            AddHeartbeatTimeout(step, last + heartbeat < now ? now : last + heartbeat);
        }
        else
        {
            step.HeartbeatTimeoutTime = null; // süre kalktı: bekleyen heartbeat alarmı bayatlar
        }
    }

    /// <summary>Zaman aşımının güncel seçeneklere göre son tarihi; o tür artık geçerli değilse null.</summary>
    private static DateTimeOffset? StepDeadline(StepInfo step, TimeoutType type) => type switch
    {
        TimeoutType.ScheduleToClose when Positive(step.Scheduled.ScheduleToCloseTimeout) is { } d => step.ScheduledTime.ToDateTimeOffset() + d,
        TimeoutType.ScheduleToStart when step.StartedTime is null && step.RetryAt is null && !step.Paused
            && Positive(step.Scheduled.ScheduleToStartTimeout) is { } d => step.AttemptScheduledTime.ToDateTimeOffset() + d,
        TimeoutType.StartToClose when step.StartedTime is { } started && Positive(step.Scheduled.StartToCloseTimeout) is { } d =>
            started.ToDateTimeOffset() + d,
        _ => null,
    };

    /// <summary>
    /// Zaman aşımı alarmı (heartbeat dışında) son tarihi güncel duruma göre yeniden hesaplar: süre kalktıysa ya da deneme
    /// başlamadıysa/başka zamanda başladıysa alarm bayattır ya da son tarihe ertelenir. Seçenek değişikliği, duraklatma ve
    /// sıfırlama aynı deneme numarasıyla son tarihi kaydırabilir; eski alarm yeni denemeyi erken bitirmesin. null: alarm
    /// işlenmeye devam etsin.
    /// </summary>
    private FlowOpResult? RecheckStepDeadline(StepInfo step, TimeoutType type, DateTimeOffset now)
    {
        if (type == TimeoutType.Heartbeat)
        {
            return null; // heartbeat alarmı kendi zamanını taşır
        }
        if (StepDeadline(step, type) is not { } deadline)
        {
            return FlowOpResult.Stale;
        }
        if (deadline > now)
        {
            AddStepTimeout(step, type, deadline, attempt: type == TimeoutType.ScheduleToClose ? 0 : null);
            return FlowOpResult.Ok;
        }
        return null;
    }

    private static TimeSpan Jitter(TimeSpan jitter) =>
        jitter > TimeSpan.Zero ? TimeSpan.FromTicks(Random.Shared.NextInt64(jitter.Ticks)) : TimeSpan.Zero;

    private static readonly string[] OptionPaths =
    [
        "taskqueue.name", "taskqueue", "scheduletoclosetimeout", "scheduletostarttimeout", "starttoclosetimeout", "heartbeattimeout",
        "retrypolicy", "retrypolicy.initialinterval", "retrypolicy.backoffcoefficient", "retrypolicy.maximuminterval",
        "retrypolicy.maximumattempts", "retrypolicy.nonretryableerrortypes", "priority", "priority.prioritykey",
        "priority.fairnesskey", "priority.fairnessweight", "startdelay",
    ];

    /// <summary>Maske yolu: snake_case ya da camelCase kabul edilir.</summary>
    private static string NormalizePath(string path) => path.Replace("_", "", StringComparison.Ordinal).ToLowerInvariant();

    private static bool IsKnownOptionPath(string path) => OptionPaths.Contains(NormalizePath(path));

    private static void ApplyOptionPath(ActivityTaskScheduledEventAttributes target, ActivityOptions source, string path)
    {
        var policy = target.RetryPolicy ?? new RetryPolicy();
        var from = source.RetryPolicy ?? new RetryPolicy();
        switch (path)
        {
            case "taskqueue.name" or "taskqueue":
                target.TaskQueue = new TaskQueue { Name = source.TaskQueue?.Name ?? "", Kind = TaskQueueKind.Normal };
                break;
            case "scheduletoclosetimeout": target.ScheduleToCloseTimeout = source.ScheduleToCloseTimeout; break;
            case "scheduletostarttimeout": target.ScheduleToStartTimeout = source.ScheduleToStartTimeout; break;
            case "starttoclosetimeout": target.StartToCloseTimeout = source.StartToCloseTimeout; break;
            case "heartbeattimeout": target.HeartbeatTimeout = source.HeartbeatTimeout; break;
            case "retrypolicy": target.RetryPolicy = NormalizeRetryPolicy(source.RetryPolicy); break;
            case "retrypolicy.initialinterval": policy.InitialInterval = from.InitialInterval; target.RetryPolicy = NormalizeRetryPolicy(policy); break;
            case "retrypolicy.backoffcoefficient": policy.BackoffCoefficient = from.BackoffCoefficient; target.RetryPolicy = NormalizeRetryPolicy(policy); break;
            case "retrypolicy.maximuminterval": policy.MaximumInterval = from.MaximumInterval; target.RetryPolicy = NormalizeRetryPolicy(policy); break;
            case "retrypolicy.maximumattempts": policy.MaximumAttempts = from.MaximumAttempts; target.RetryPolicy = NormalizeRetryPolicy(policy); break;
            case "retrypolicy.nonretryableerrortypes":
                policy.NonRetryableErrorTypes.Clear();
                policy.NonRetryableErrorTypes.Add(from.NonRetryableErrorTypes);
                target.RetryPolicy = NormalizeRetryPolicy(policy);
                break;
            case "priority": target.Priority = source.Priority; break;
            // Alan alan (Temporal: activityoptions.MergeActivityOptions); kaynakta öncelik yoksa istek baştan reddedilir.
            case "priority.prioritykey": (target.Priority = target.Priority?.Clone() ?? new Priority()).PriorityKey = source.Priority.PriorityKey; break;
            case "priority.fairnesskey": (target.Priority = target.Priority?.Clone() ?? new Priority()).FairnessKey = source.Priority.FairnessKey; break;
            case "priority.fairnessweight": (target.Priority = target.Priority?.Clone() ?? new Priority()).FairnessWeight = source.Priority.FairnessWeight; break;
        }
    }
}
