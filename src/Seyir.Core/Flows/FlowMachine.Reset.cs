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

    /// <summary>
    /// Yeniden kurulmuş run'ın ilk yazısı (Temporal: failWorkflowTask, reapplyEvents, ScheduleWorkflowTask): R'deki başlamış
    /// turn ResetWorkflow nedeniyle başarısız yazılır, base'in R'den sonraki signal'ları yeniden uygulanır ve yeni turn ilk
    /// denemeyle zamanlanır. <paramref name="reapply"/>'daki signal dışı olaylar atlanır.
    /// </summary>
    public void CompleteReset(Guid baseRunId, string reason, IEnumerable<HistoryEvent> reapply, DateTimeOffset now)
    {
        ArgumentNullException.ThrowIfNull(reapply);
        var turn = Info.Turn is { StartedEventId: > 0 } started ? started
            : throw new InvalidOperationException("A rebuilt run must have a started workflow task.");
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
        foreach (var e in reapply)
        {
            if (e.WorkflowExecutionSignaledEventAttributes is not { } s)
            {
                continue;
            }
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
    /// Reset'in güncel run'a düşen kısmı: çalışıyorsa sonlandırılır (kimlik <see cref="ResetterIdentity"/>; ebeveyne
    /// bildirilmez, yeni run ebeveynin child'ı olarak sürer) ve yeni run aynı yazıda current olur. Kapanmış run'da
    /// yalnızca current taşınır.
    /// </summary>
    public FlowOpResult TerminateForReset(FlowMachine next, string reason, DateTimeOffset now)
    {
        ArgumentNullException.ThrowIfNull(next);
        if (IsRunning)
        {
            _terminatedByReset = true;
            TerminateRun(reason, null, ResetterIdentity, now, StartedTurnToForceClose(ResetterIdentity, failure: null));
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
