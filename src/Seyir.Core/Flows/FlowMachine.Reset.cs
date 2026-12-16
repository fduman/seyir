using Seyir.Protocol.Node;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.Failure.V1;
using Temporalio.Api.History.V1;

namespace Seyir.Core.Flows;

/// <summary>Reset'in iki yanı: yeni run'ın ilk yazısı ve güncel run'ın sonlandırılması (Temporal: workflowResetter).</summary>
public sealed partial class FlowMachine
{
    /// <summary>Reset'in sonlandırmasındaki kimlik (Temporal: consts.IdentityResetter); ebeveyne bildirim bununla atlanır.</summary>
    internal const string ResetterIdentity = "history-resetter";

    private FlowMachine? _resetSuccessor;
    private bool _terminatedByReset;
    // Run reset'in tabanı olarak sonlandı: bu olaydan önce başlatılmış child'lara kapanış politikası uygulanmaz (yeni run
    // onları devraldı). 0: hepsine uygulanır.
    private long _spareChildrenBefore;
    // Reset'in yeniden uygulaması sürüyor: dış olaylar doğrudan yazılır, turn sonunda bir kez zamanlanır.
    private bool _reapplying;

    /// <summary>Turn sürerken gelen kutusunda bekleyen olaylar (reset'te yeniden uygulanacak signal'lar için).</summary>
    public IEnumerable<HistoryEvent> BufferedEvents => _inbox.Concat(PendingView.NewInbox);

    /// <summary>Reset'le doğan run'ın journal ağacını paylaştığı taban run (yazı, tabanın hâlâ var olmasını koşul koyar).</summary>
    public Guid? ResetBaseRunId { get; private set; }

    /// <summary>
    /// Yeniden kurulmuş run'ın ilk yazısı (Temporal: failWorkflowTask, reapplyEvents, ScheduleWorkflowTask): R'deki turn
    /// (başlamamışsa önce sunucu adına başlatılır) ResetWorkflow nedeniyle başarısız yazılır, base'in R'den sonraki signal'ları yeniden uygulanır ve yeni turn ilk
    /// denemeyle zamanlanır. <paramref name="reapply"/> sırayla uygulanır: signal'lar ve (yalnızca base'den) devralınan
    /// child'ların R'den sonraki olayları (Temporal: reapplyChildEvents; başlama, başlatılamama, kapanış) ve başlatma eklemeleri
    /// (<see cref="AttachToRun"/>), base'in sürdürdüğü Nexus işlemlerinin sonuçları (<see cref="ReapplyNexusEvent"/>). Kaydı olmayan ya da
    /// başka bir child'a ait olaylar ve diğer türler atlanır. Update'ler (kabul edilmiş ya da geçmişe yazılmış istekler)
    /// yeni run'a UpdateAdmitted olarak yazılır (Temporal: origin REAPPLY); runner onları yeniden işler.
    /// </summary>
    public void CompleteReset(Guid baseRunId, string reason, IEnumerable<HistoryEvent> reapply, DateTimeOffset now)
    {
        ArgumentNullException.ThrowIfNull(reapply);
        ResetBaseRunId = baseRunId;
        var turn = Info.Turn ?? throw new InvalidOperationException("A rebuilt run must have a workflow task.");
        var events = reapply.Where(e => e.WorkflowExecutionSignaledEventAttributes is not null || IsChildEvent(e) || IsNexusOutcome(e) || IsOptionsUpdated(e) || ReappliedUpdate(e) is not null).ToList();
        int signalCount = events.Count(e => e.WorkflowExecutionSignaledEventAttributes is not null);
        int updateCount = events.Select(ReappliedUpdate).Where(r => r is not null).Select(r => r!.Meta.UpdateId).Distinct(StringComparer.Ordinal).Count();
        // Sınırı aşan reset reddedilir: yoksa yeni run doğduğu yazıda sonlandırılırdı (Temporal bunu denetlemez). Child
        // kapanışından önce yazılabilecek Started için iki olay sayılır.
        if (Info.SignalCount + signalCount > _limits.MaxSignalsPerRun
            || Info.Updates.Count + updateCount > _limits.MaxUpdatesPerRun
            || NextEventId - 1 + events.Count + (events.Count - signalCount - updateCount) + SignalHistoryHeadroom > _limits.MaxHistoryEvents)
        {
            throw new ResetRefusedException("Reapplying the events after the reset point would exceed the run's signal, update or history limit.");
        }
        if (turn.StartedEventId == 0)
        {
            // Temporal: dağıtılmayan, hemen başarısız yazılan yapay başlatma.
            var started = NewEvent(EventType.WorkflowTaskStarted, now);
            started.WorkflowTaskStartedEventAttributes = new WorkflowTaskStartedEventAttributes
            {
                ScheduledEventId = turn.ScheduledEventId,
                Identity = ServerIdentity,
                RequestId = Guid.CreateVersion7().ToString(),
                HistorySizeBytes = Info.HistorySizeBytes,
            };
            Append(started);
            turn.StartedEventId = started.EventId;
        }
        var failed = NewEvent(EventType.WorkflowTaskFailed, now);
        failed.WorkflowTaskFailedEventAttributes = new WorkflowTaskFailedEventAttributes
        {
            ScheduledEventId = turn.ScheduledEventId,
            StartedEventId = turn.StartedEventId,
            Cause = WorkflowTaskFailedCause.ResetWorkflow,
            Failure = new Failure { Message = reason, ResetWorkflowFailureInfo = new ResetWorkflowFailureInfo() },
            Identity = ServerIdentity,
            BaseRunId = baseRunId.ToString(),
            NewRunId = Info.RunId,
            ForkEventVersion = Info.LastWriteVersion,
        };
        Append(failed);
        Info.Turn = null;
        _reapplying = true;
        try
        {
            foreach (var e in events)
            {
                if (ReappliedUpdate(e) is { } update)
                {
                    AdmitUpdateInHistory(update, UpdateAdmittedEventOrigin.Reapply, now);
                    continue;
                }
                if (IsOptionsUpdated(e))
                {
                    ReapplyOptionsUpdated(e, now);
                    continue;
                }
                if (IsNexusOutcome(e))
                {
                    ReapplyNexusEvent(e, now);
                    continue;
                }
                if (e.WorkflowExecutionSignaledEventAttributes is not { } s)
                {
                    ReapplyChildEvent(e, now);
                    continue;
                }
                Info.SignalCount++;
                if (!string.IsNullOrEmpty(s.RequestId) && !Info.SignalRequestIds.Contains(s.RequestId))
                {
                    Info.SignalRequestIds.Add(s.RequestId);
                }
                Append(SignaledEvent(new FlowSignal(s.SignalName, s.Input, s.Header, s.Identity, s.RequestId, s.ExternalWorkflowExecution) { Links = e.Links }, now));
            }
        }
        finally
        {
            _reapplying = false;
        }
        ScheduleTurn(now, attempt: 1);
        UpdateWaitReasons(now);
    }

    /// <summary>
    /// Reset'in güncel run'a düşen kısmı: çalışıyorsa sonlandırılır (kimlik <see cref="ResetterIdentity"/>; yeni run aynı
    /// child'sa ebeveyne bildirilmez, yeni run onun yerine sürer) ve yeni run aynı yazıda current olur. Kapanmış run'da
    /// yalnızca current taşınır.
    /// </summary>
    /// <param name="isBase">Bu run reset'in tabanı: yeni run'ın kimliği reset_run_id'ye yazılır (Temporal: UpdateResetRunID;
    /// yalnızca Describe için, child kapanışının yönlendirmesi soya bakar).</param>
    public FlowOpResult TerminateForReset(FlowMachine next, string reason, DateTimeOffset now, bool isBase = false)
    {
        ArgumentNullException.ThrowIfNull(next);
        if (isBase)
        {
            Info.ResetRunId = next.Info.RunId;
            _catalogChanged = true;
            _spareChildrenBefore = next.Info.ResetPointEventId;
        }
        if (IsRunning)
        {
            // Yeni run aynı ebeveynin aynı child'ıysa bildirim onun kapanışına kalır; değilse (ID yeniden kullanılmış)
            // ebeveyn bu run'ın sonlandığını öğrenmeli.
            _terminatedByReset = next.Info.ParentFlowId == Info.ParentFlowId && next.Info.ParentRunId == Info.ParentRunId
                && next.Info.ParentInitiatedEventId == Info.ParentInitiatedEventId;
            // Temporal: başlamış turn sunucu kimliğiyle, sonlandırma resetter kimliğiyle yazılır.
            TerminateRun(reason, null, ResetterIdentity, now, StartedTurnToForceClose(ServerIdentity, failure: null));
        }
        _resetSuccessor = next;
        return FlowOpResult.Ok;
    }

    /// <summary>Reset'in yeni run'ı (kapanışla aynı yazıda current olur). Alındıktan sonra temizlenir.</summary>
    public FlowMachine? TakeResetSuccessor()
    {
        var next = _resetSuccessor;
        _resetSuccessor = null;
        return next;
    }

    /// <summary>
    /// Reset'te yeniden uygulanan update'in isteği (Temporal: reapplyEvents): UpdateAdmitted'in, ya da isteği taşıyan
    /// UpdateAccepted'in (taşımıyorsa önünde UpdateAdmitted vardır, o uygulanır). İkisi de yeni run'a UpdateAdmitted olur.
    /// </summary>
    internal static Temporalio.Api.Update.V1.Request? ReappliedUpdate(HistoryEvent e) =>
        e.WorkflowExecutionUpdateAdmittedEventAttributes?.Request ?? e.WorkflowExecutionUpdateAcceptedEventAttributes?.AcceptedRequest;

    /// <summary>Reset'te yeniden uygulanan child olayı (Temporal: reapplyChildEvents'in türleri).</summary>
    internal static bool IsChildEvent(HistoryEvent e) => e.EventType is EventType.StartChildWorkflowExecutionFailed
        or EventType.ChildWorkflowExecutionStarted or EventType.ChildWorkflowExecutionCompleted or EventType.ChildWorkflowExecutionFailed
        or EventType.ChildWorkflowExecutionCanceled or EventType.ChildWorkflowExecutionTimedOut or EventType.ChildWorkflowExecutionTerminated;

    /// <summary>
    /// Devralınan child'ın base'de R'den sonra yazılmış olayı yeni run'a (Temporal: reapplyChildEvents). Kayıt yoksa, başka
    /// bir child'a aitse ya da durum uymuyorsa (ör. başlaması zaten yazılmış) atlanır.
    /// </summary>
    private void ReapplyChildEvent(HistoryEvent e, DateTimeOffset now)
    {
        long initiated;
        string workflowId;
        switch (e.AttributesCase)
        {
            case HistoryEvent.AttributesOneofCase.StartChildWorkflowExecutionFailedEventAttributes:
                (initiated, workflowId) = (e.StartChildWorkflowExecutionFailedEventAttributes.InitiatedEventId, e.StartChildWorkflowExecutionFailedEventAttributes.WorkflowId);
                break;
            case HistoryEvent.AttributesOneofCase.ChildWorkflowExecutionStartedEventAttributes:
                (initiated, workflowId) = (e.ChildWorkflowExecutionStartedEventAttributes.InitiatedEventId, e.ChildWorkflowExecutionStartedEventAttributes.WorkflowExecution.WorkflowId);
                break;
            default:
                var (closedInitiated, child, close) = ChildCloseOf(e);
                if (child is not null && close is not null)
                {
                    RecordChildClosed(closedInitiated, child, "", close, now);
                }
                return;
        }
        if (!_links.TryGetValue(initiated, out var link) || link.Kind != LinkKind.Child || link.Execution.WorkflowId != workflowId)
        {
            return;
        }
        if (e.ChildWorkflowExecutionStartedEventAttributes is { } started)
        {
            RecordChildStartOutcome(link, DeliverOutcome.Delivered, started.WorkflowExecution.RunId, now, started.Header);
        }
        else
        {
            RecordChildStartOutcome(link, e.StartChildWorkflowExecutionFailedEventAttributes.Cause == StartChildWorkflowExecutionFailedCause.WorkflowAlreadyExists
                ? DeliverOutcome.AlreadyStarted : DeliverOutcome.NotFound, null, now);
        }
    }

    /// <summary>Child kapanış olayından, child'ın kendi kapanış olayı (RecordChildClosed'ın beklediği biçim).</summary>
    private static (long InitiatedEventId, WorkflowExecution? Child, HistoryEvent? Close) ChildCloseOf(HistoryEvent e)
    {
        var close = new HistoryEvent();
        switch (e.AttributesCase)
        {
            case HistoryEvent.AttributesOneofCase.ChildWorkflowExecutionCompletedEventAttributes:
                var completed = e.ChildWorkflowExecutionCompletedEventAttributes;
                close.WorkflowExecutionCompletedEventAttributes = new WorkflowExecutionCompletedEventAttributes { Result = completed.Result };
                return (completed.InitiatedEventId, completed.WorkflowExecution, close);
            case HistoryEvent.AttributesOneofCase.ChildWorkflowExecutionFailedEventAttributes:
                var failed = e.ChildWorkflowExecutionFailedEventAttributes;
                close.WorkflowExecutionFailedEventAttributes = new WorkflowExecutionFailedEventAttributes { Failure = failed.Failure, RetryState = failed.RetryState };
                return (failed.InitiatedEventId, failed.WorkflowExecution, close);
            case HistoryEvent.AttributesOneofCase.ChildWorkflowExecutionCanceledEventAttributes:
                var canceled = e.ChildWorkflowExecutionCanceledEventAttributes;
                close.WorkflowExecutionCanceledEventAttributes = new WorkflowExecutionCanceledEventAttributes { Details = canceled.Details };
                return (canceled.InitiatedEventId, canceled.WorkflowExecution, close);
            case HistoryEvent.AttributesOneofCase.ChildWorkflowExecutionTimedOutEventAttributes:
                var timedOut = e.ChildWorkflowExecutionTimedOutEventAttributes;
                close.WorkflowExecutionTimedOutEventAttributes = new WorkflowExecutionTimedOutEventAttributes { RetryState = timedOut.RetryState };
                return (timedOut.InitiatedEventId, timedOut.WorkflowExecution, close);
            case HistoryEvent.AttributesOneofCase.ChildWorkflowExecutionTerminatedEventAttributes:
                var terminated = e.ChildWorkflowExecutionTerminatedEventAttributes;
                close.WorkflowExecutionTerminatedEventAttributes = new WorkflowExecutionTerminatedEventAttributes();
                return (terminated.InitiatedEventId, terminated.WorkflowExecution, close);
            default:
                return (0, null, null);
        }
    }
}
