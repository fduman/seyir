using Google.Protobuf.WellKnownTypes;
using Seyir.Core.Rules;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.History.V1;
using Temporalio.Api.Workflow.V1;

namespace Seyir.Core.Flows;

/// <summary>
/// Workflow duraklatma (Temporal: PauseWorkflowExecution, UnpauseWorkflowExecution) ve activity kuralları (Temporal
/// workflow rule'u: activity başlarken koşula uyan activity duraklatılır).
/// <para>
/// Duraklatılmış run çalışıyor sayılır (iç status Running), dışarıya PAUSED görünür. Yeni turn zamanlanmaz, turn ve
/// activity dağıtılmaz; dış olaylar (signal, timer, activity sonucu, iptal isteği) geçmişe yazılır. Çalışan turn ve
/// activity'ler sürer. Duraklatma kalkınca bekleyen turn ve başlamamış activity'ler dağıtılır, turn yoksa bir turn açılır.
/// </para>
/// </summary>
public sealed partial class FlowMachine
{
    /// <summary>Run duraklatıldı (Temporal: status PAUSED).</summary>
    public bool IsPaused => Info.Pause is not null;

    /// <summary>
    /// Run'ı duraklatır: <c>WorkflowExecutionPaused</c> yazılır (turn çalışıyorsa turn bitince). Zaten duraklatılmışsa aynı
    /// <paramref name="requestId"/> ile işlemsiz <see cref="FlowOpResult.Ok"/>, değilse <see cref="FlowOpResult.Stale"/>.
    /// Workflow olmayan flow'da <see cref="FlowOpResult.Invalid"/>.
    /// </summary>
    public FlowOpResult PauseWorkflow(string identity, string reason, string requestId, DateTimeOffset now)
    {
        ArgumentNullException.ThrowIfNull(identity);
        ArgumentNullException.ThrowIfNull(reason);
        ArgumentNullException.ThrowIfNull(requestId);
        if (!HasTurns)
        {
            return FlowOpResult.Invalid;
        }
        if (!IsRunning)
        {
            return FlowOpResult.Closed;
        }
        if (Info.Pause is { } pause)
        {
            return pause.RequestId.Length > 0 && pause.RequestId == requestId ? FlowOpResult.Ok : FlowOpResult.Stale;
        }
        if (Info.Turn is { StartedEventId: 0 } pending)
        {
            FailTurnForPause(pending, now); // Temporal: Paused olayından önce, aynı yazıda
        }
        Info.Pause = new FlowPause { PausedTime = Timestamp.FromDateTimeOffset(now), Identity = identity, Reason = reason, RequestId = requestId };
        var paused = NewEvent(EventType.WorkflowExecutionPaused, now);
        paused.WorkerMayIgnore = true;
        paused.WorkflowExecutionPausedEventAttributes = new WorkflowExecutionPausedEventAttributes
        {
            Identity = identity,
            Reason = reason,
            RequestId = requestId,
        };
        AddQuietEvent(paused);
        _catalogChanged = true;
        RefreshPauseInfoAttribute();
        UpdateWaitReasons(now);
        return FlowOpResult.Ok;
    }

    /// <summary>
    /// Zamanlanmış ama başlamamış turn duraklatmada başarısız sayılır (Temporal: ApplyWorkflowExecutionPausedEvent →
    /// failWorkflowTask, neden 39 <c>WORKFLOW_PAUSE_REQUESTED_BEFORE_TASK_STARTED</c>, kimlik <c>history-service</c>).
    /// Geçmiş Temporal'daki gibi <c>WorkflowTaskFailed</c>, ardından <c>WorkflowExecutionPaused</c> olur; spekülatif turn
    /// Temporal'daki gibi önce <c>WorkflowTaskScheduled</c> ve sentezlenmiş bir <c>WorkflowTaskStarted</c> (zaman Unix 0,
    /// istek kimliği <c>emptyUuid</c>) ile yazılır. Sticky kapanır. Yeni turn açılmaz; duraklatma kalkınca
    /// <see cref="UnpauseWorkflow"/> 1. denemeyle yeni bir turn zamanlar (Temporal: deneme sayacı 1'e döner). Kuyruktaki
    /// görev, geri çekilme ve sticky zaman aşımı alarmları turn'ü bulamayıp bayatlar.
    /// </summary>
    private void FailTurnForPause(TurnInfo turn, DateTimeOffset now)
    {
        if (turn.Speculative)
        {
            Materialize(withTasks: false); // Scheduled ayrılmış kimliğiyle; turn bu yazıda biter
            var started = NewEvent(EventType.WorkflowTaskStarted, DateTimeOffset.UnixEpoch);
            started.WorkflowTaskStartedEventAttributes = new WorkflowTaskStartedEventAttributes
            {
                ScheduledEventId = turn.ScheduledEventId,
                Identity = ServerIdentity,
                RequestId = EmptyUuidRequestId,
            };
            Append(started);
            turn.StartedEventId = started.EventId;
        }
        var failed = NewEvent(EventType.WorkflowTaskFailed, now);
        failed.WorkflowTaskFailedEventAttributes = new WorkflowTaskFailedEventAttributes
        {
            ScheduledEventId = turn.ScheduledEventId,
            StartedEventId = turn.StartedEventId,
            Cause = WorkflowTaskFailedCause.WorkflowPauseRequestedBeforeTaskStarted,
            Identity = ServerIdentity,
        };
        Append(failed);
        ClearSticky();
        Info.Turn = null;
    }

    /// <summary>Temporal'ın başlamamış workflow task'ının istek kimliği (<c>emptyUUID</c> sabiti).</summary>
    internal const string EmptyUuidRequestId = "emptyUuid";

    /// <summary>
    /// Duraklatmayı kaldırır: <c>WorkflowExecutionUnpaused</c> yazılır, başlamamış activity'ler dağıtılır, turn yoksa
    /// 1. denemeyle yeni turn zamanlanır (Temporal: unpause her zaman bir workflow task ister). Önceki sürümün duraklattığı
    /// run'da kalmış başlamamış turn yeniden dağıtılır. Duraklatılmamışsa
    /// <see cref="FlowOpResult.Stale"/>.
    /// </summary>
    public FlowOpResult UnpauseWorkflow(string identity, string reason, string requestId, DateTimeOffset now)
    {
        ArgumentNullException.ThrowIfNull(identity);
        ArgumentNullException.ThrowIfNull(reason);
        ArgumentNullException.ThrowIfNull(requestId);
        if (!HasTurns)
        {
            return FlowOpResult.Invalid;
        }
        if (!IsRunning)
        {
            return FlowOpResult.Closed;
        }
        if (Info.Pause is null)
        {
            return FlowOpResult.Stale;
        }
        Info.Pause = null;
        var unpaused = NewEvent(EventType.WorkflowExecutionUnpaused, now);
        unpaused.WorkerMayIgnore = true;
        unpaused.WorkflowExecutionUnpausedEventAttributes = new WorkflowExecutionUnpausedEventAttributes
        {
            Identity = identity,
            Reason = reason,
            RequestId = requestId,
        };
        AddQuietEvent(unpaused);
        // Duraklatılmışken yalnızca başlamış turn kalabilir (başlamamışı PauseWorkflow kapattı, yenisi zamanlanmaz): o turn
        // bitince gelen kutusundaki olay yeni turn açar. Turn yoksa Temporal gibi 1. denemeyle yeni turn.
        if (Info.Turn is null)
        {
            if (Info.FirstTurnTime is { } first)
            {
                if (first.ToDateTimeOffset() <= now)
                {
                    StartFirstTurn(now); // ilk turn alarmı duraklatılmışken ateşlenmedi; ateşlendiyse FirstTurnTime boştur
                }
            }
            else
            {
                ScheduleTurn(now, attempt: 1);
            }
        }
        else if (Info.Turn is { StartedEventId: 0, Speculative: false, RetryAt: null } legacy)
        {
            AddTurnDispatch(legacy, now); // eski sürümün duraklattığı run: başlamamış turn'ü dağıtılmadan bekletiyordu
        }
        foreach (var step in _steps.Values)
        {
            if (step.StartedTime is null && !step.Paused && step.RetryAt is null)
            {
                AddStepDispatchTask(step, now); // süreleri duraklatma sırasında da işledi; geri çekilmedeki deneme kendi alarmıyla
            }
        }
        _catalogChanged = true;
        RefreshPauseInfoAttribute();
        UpdateWaitReasons(now);
        return FlowOpResult.Ok;
    }

    /// <summary>
    /// Workflow'a iş çıkarmayan olaylar (duraklatma, seçenek güncellemesi): turn çalışıyorsa gelen kutusuna (Temporal:
    /// bufferable), değilse geçmişe. Turn açmaz.
    /// </summary>
    private void AddQuietEvent(HistoryEvent e)
    {
        if (TurnInFlight)
        {
            Pending.NewInbox.Add(e);
        }
        else
        {
            Append(e);
        }
    }

    /// <summary>Duraklatılmış varlıkları listeleyen önceden tanımlı search attribute (Temporal: sadefs.TemporalPauseInfo).</summary>
    public const string PauseInfoAttribute = "TemporalPauseInfo";

    /// <summary>
    /// <see cref="PauseInfoAttribute"/>'u duraklatma durumundan yeniden hesaplar (Temporal: updatePauseInfoSearchAttribute).
    /// Değerler: run duraklatılmışsa <c>Workflow:&lt;workflow id&gt;</c> ve gerekçe boş değilse <c>Reason:&lt;gerekçe&gt;</c>;
    /// duraklatılmış her bekleyen activity türü için bir kez <c>property:activityType=&lt;tür&gt;</c> (Temporal'da map sırası,
    /// burada sıralı). Liste boşsa attribute kaldırılır. Değişmediyse görünürlük yazılmaz. Workflow olmayan flow'da yok.
    /// </summary>
    private void RefreshPauseInfoAttribute()
    {
        if (!HasTurns)
        {
            return;
        }
        List<string>? entries = null;
        if (Info.Pause is { } pause)
        {
            entries = ["Workflow:" + Info.FlowId];
            if (pause.Reason.Length > 0)
            {
                entries.Add("Reason:" + pause.Reason);
            }
        }
        SortedSet<string>? types = null;
        foreach (var step in _steps.Values)
        {
            if (step.Paused)
            {
                (types ??= new SortedSet<string>(StringComparer.Ordinal)).Add(step.Scheduled.ActivityType?.Name ?? "");
            }
        }
        if (types is not null)
        {
            entries ??= [];
            entries.AddRange(types.Select(t => "property:activityType=" + t));
        }
        var fields = Info.SearchAttributes?.IndexedFields;
        if (entries is null)
        {
            if (fields is not null && fields.Remove(PauseInfoAttribute))
            {
                if (fields.Count == 0)
                {
                    Info.SearchAttributes = null;
                }
                _catalogChanged = true;
            }
            return;
        }
        var payload = new Temporalio.Api.Common.V1.Payload
        {
            Metadata =
            {
                ["encoding"] = Google.Protobuf.ByteString.CopyFromUtf8("json/plain"),
                ["type"] = Google.Protobuf.ByteString.CopyFromUtf8("KeywordList"),
            },
            Data = Google.Protobuf.ByteString.CopyFrom(JsonList(entries)),
        };
        if (fields is not null && fields.TryGetValue(PauseInfoAttribute, out var current) && current.Equals(payload))
        {
            return;
        }
        Info.SearchAttributes ??= new Temporalio.Api.Common.V1.SearchAttributes();
        Info.SearchAttributes.IndexedFields[PauseInfoAttribute] = payload;
        _catalogChanged = true;
    }

    private static byte[] JsonList(List<string> items)
    {
        var buffer = new System.Buffers.ArrayBufferWriter<byte>();
        using (var writer = new System.Text.Json.Utf8JsonWriter(buffer,
                   new System.Text.Json.JsonWriterOptions { Encoder = System.Text.Encodings.Web.JavaScriptEncoder.UnsafeRelaxedJsonEscaping }))
        {
            writer.WriteStartArray();
            foreach (string item in items)
            {
                writer.WriteStringValue(item);
            }
            writer.WriteEndArray();
        }
        return buffer.WrittenSpan.ToArray();
    }

    /// <summary>Duraklatılmış run'ın dışarıya görünen durumu (Temporal: WorkflowExecutionExtendedInfo.pause_info).</summary>
    public static WorkflowExecutionPauseInfo? PauseInfoOf(FlowInfo info)
    {
        ArgumentNullException.ThrowIfNull(info);
        return info.Pause is { } pause
            ? new WorkflowExecutionPauseInfo { Identity = pause.Identity, PausedTime = pause.PausedTime, Reason = pause.Reason }
            : null;
    }

    // ------------------------------------------------------------------ activity kuralları

    /// <summary>
    /// Activity kuralları step'i duraklatıyor mu; duraklatıyorsa step duraklatılır (PauseInfo.Rule) ve true. Temporal'ın üç
    /// değerlendirme noktası: ilk denemenin başlaması, başarısız denemenin yeniden denenmesi (durum <c>Started</c>, deneme
    /// artmadan) ve geri çekilme alarmı. Workflow olmayan flow'larda (standalone activity) uygulanmaz.
    /// </summary>
    private bool PauseByActivityRule(StepInfo step, string state, DateTimeOffset now)
    {
        if (_limits.Rules is not { HasActivityRules: true } rules || !HasTurns || step.Paused)
        {
            return false;
        }
        if (rules.ActivityPauseOf(RuleSubject, ActivitySubjectOf(step, state)) is not { } rule)
        {
            return false;
        }
        PauseStepByRule(step, rule, now);
        return true;
    }

    /// <remarks>
    /// Durum Temporal'ın <c>getActivityState</c>'i gibidir: başlamış deneme <c>Started</c>, değilse iptal istenmişse
    /// <c>CancelRequested</c>. <c>BackoffInterval</c> Temporal'daki gibi bu denemenin zamanlandığı an (geri çekilmedeyse
    /// <c>RetryAt</c>) ile önceki denemenin bittiği an arasıdır.
    /// </remarks>
    private static ActivitySubject ActivitySubjectOf(StepInfo step, string state) =>
        new(step.ActivityId, step.Scheduled.ActivityType?.Name ?? "", step.Scheduled.TaskQueue?.Name ?? "",
            state != "Started" && step.CancelRequestedEventId != 0 ? "CancelRequested" : state, step.Attempt, BackoffOf(step));

    private static TimeSpan? BackoffOf(StepInfo step) =>
        step.LastAttemptCompleteTime is { } completed && (step.RetryAt ?? step.AttemptScheduledTime) is { } scheduled
            ? scheduled.ToDateTimeOffset() - completed.ToDateTimeOffset()
            : null;

    private void PauseStepByRule(StepInfo step, WorkflowRuleBook.ActivityRule rule, DateTimeOffset now)
    {
        step.Paused = true;
        step.PauseInfo = new PendingActivityInfo.Types.PauseInfo
        {
            PauseTime = Timestamp.FromDateTimeOffset(now),
            Rule = new PendingActivityInfo.Types.PauseInfo.Types.Rule { RuleId = rule.Id, Identity = rule.CreatedBy, Reason = rule.Reason },
        };
        Pending.UpsertSteps.Add(step.ScheduledEventId);
        RefreshPauseInfoAttribute();
    }

    /// <summary>
    /// Kuralı bu run'ın bekleyen activity'lerine hemen uygular (Temporal: TriggerWorkflowRule). Run kuralın workflow
    /// koşuluna uymuyorsa hiçbir şey olmaz. <paramref name="applied"/>: en az bir activity duraklatıldı.
    /// </summary>
    public FlowOpResult TriggerActivityRule(WorkflowRuleBook.ActivityRule rule, DateTimeOffset now, out bool applied)
    {
        ArgumentNullException.ThrowIfNull(rule);
        applied = false;
        if (!HasTurns)
        {
            return FlowOpResult.Invalid;
        }
        if (!IsRunning)
        {
            return FlowOpResult.Closed;
        }
        if (rule.Realm != RuleSubject.Realm || !rule.MatchesWorkflow(RuleSubject))
        {
            return FlowOpResult.Ok;
        }
        foreach (var step in _steps.Values)
        {
            if (!step.Paused && rule.MatchesActivity(ActivitySubjectOf(step, step.StartedTime is not null ? "Started" : "Scheduled")))
            {
                PauseStepByRule(step, rule, now);
                applied = true;
            }
        }
        if (applied)
        {
            UpdateWaitReasons(now);
        }
        return FlowOpResult.Ok;
    }
}
