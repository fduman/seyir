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

    /// <summary>Turn sürerken gelen kutusunda bekleyen olaylar (reset'te yeniden uygulanacak signal'lar için).</summary>
    public IEnumerable<HistoryEvent> BufferedEvents => _inbox.Concat(_newInbox);

    /// <summary>Reset'le doğan run'ın journal ağacını paylaştığı taban run (yazı, tabanın hâlâ var olmasını koşul koyar).</summary>
    public Guid? ResetBaseRunId { get; private set; }

    /// <summary>
    /// Yeniden kurulmuş run'ın ilk yazısı (Temporal: failWorkflowTask, reapplyEvents, ScheduleWorkflowTask): R'deki turn
    /// (başlamamışsa önce sunucu adına başlatılır) ResetWorkflow nedeniyle başarısız yazılır, base'in R'den sonraki signal'ları yeniden uygulanır ve yeni turn ilk
    /// denemeyle zamanlanır. <paramref name="reapply"/>'daki signal dışı olaylar atlanır.
    /// </summary>
    public void CompleteReset(Guid baseRunId, string reason, IEnumerable<HistoryEvent> reapply, DateTimeOffset now)
    {
        ArgumentNullException.ThrowIfNull(reapply);
        ResetBaseRunId = baseRunId;
        var turn = Info.Turn ?? throw new InvalidOperationException("A rebuilt run must have a workflow task.");
        var signals = reapply.Where(e => e.WorkflowExecutionSignaledEventAttributes is not null).ToList();
        // Sınırı aşan reset reddedilir: yoksa yeni run doğduğu yazıda sonlandırılırdı (Temporal bunu denetlemez).
        if (Info.SignalCount + signals.Count > _limits.MaxSignalsPerRun
            || NextEventId - 1 + signals.Count + SignalHistoryHeadroom > _limits.MaxHistoryEvents)
        {
            throw new ResetRefusedException("Reapplying the signals after the reset point would exceed the run's signal or history limit.");
        }
        if (turn.StartedEventId == 0)
        {
            // Temporal: dağıtılmayan, hemen başarısız yazılan yapay başlatma.
            var started = NewEvent(EventType.WorkflowTaskStarted, now);
            started.WorkflowTaskStartedEventAttributes = new WorkflowTaskStartedEventAttributes
            {
                ScheduledEventId = turn.ScheduledEventId,
                Identity = ServerIdentity,
                RequestId = Guid.NewGuid().ToString(),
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
        foreach (var e in signals)
        {
            var s = e.WorkflowExecutionSignaledEventAttributes;
            Info.SignalCount++;
            if (!string.IsNullOrEmpty(s.RequestId) && !Info.SignalRequestIds.Contains(s.RequestId))
            {
                Info.SignalRequestIds.Add(s.RequestId);
            }
            Append(SignaledEvent(new FlowSignal(s.SignalName, s.Input, s.Header, s.Identity, s.RequestId, s.ExternalWorkflowExecution), now));
        }
        ScheduleTurn(now, attempt: 1);
        UpdateWaitReasons(now);
    }

    /// <summary>
    /// Reset'in güncel run'a düşen kısmı: çalışıyorsa sonlandırılır (kimlik <see cref="ResetterIdentity"/>; yeni run aynı
    /// child'sa ebeveyne bildirilmez, yeni run onun yerine sürer) ve yeni run aynı yazıda current olur. Kapanmış run'da
    /// yalnızca current taşınır.
    /// </summary>
    public FlowOpResult TerminateForReset(FlowMachine next, string reason, DateTimeOffset now)
    {
        ArgumentNullException.ThrowIfNull(next);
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
}
