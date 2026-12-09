using Google.Protobuf.WellKnownTypes;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Activity.V1;
using Temporalio.Api.Command.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.Failure.V1;
using Temporalio.Api.History.V1;

namespace Seyir.Core.Flows;

/// <summary>Standalone activity'nin zamanlaması (Temporal: StartActivityExecutionRequest'in activity kısmı).</summary>
public sealed record StandaloneActivity(ScheduleActivityTaskCommandAttributes Attributes, TimeSpan StartDelay = default);

/// <summary>
/// Standalone activity (Temporal: StartActivityExecution): turn'süz, tek step'li bir flow. Step'in bütün davranışı
/// (dağıtım, deneme, zaman aşımları, heartbeat, pause/reset) workflow activity'siyle ortaktır; step bitince yürütme o
/// sonuçla kapanır. Flow kimliği ayrı bir alanda (<see cref="ActivityFlowId"/>): workflow kimlikleriyle çakışmaz.
/// </summary>
public sealed partial class FlowMachine
{
    /// <summary>Standalone activity flow kimliklerinin öneki (workflow kimliklerinde kullanılmayan bir ayırıcıyla).</summary>
    public const string ActivityFlowPrefix = "\u001Factivity\u001F";

    /// <summary>Flow türü: standalone activity.</summary>
    public const int StandaloneActivityKind = 1;

    public static string ActivityFlowId(string activityId) => ActivityFlowPrefix + activityId;

    public static bool IsActivityFlowId(string flowId) => flowId.StartsWith(ActivityFlowPrefix, StringComparison.Ordinal);

    /// <summary>Flow kimliğinin activity kimliği (standalone değilse kendisi).</summary>
    public static string ActivityIdOf(string flowId) => IsActivityFlowId(flowId) ? flowId[ActivityFlowPrefix.Length..] : flowId;

    /// <summary>Workflow mu (turn'leri var); standalone activity ve schedule değil.</summary>
    public bool HasTurns => Info.Kind == 0;

    /// <summary>Bu flow bir standalone activity mi.</summary>
    public bool IsStandaloneActivity => Info.Kind == StandaloneActivityKind;

    /// <summary>Standalone activity'nin tek step'i (kapanmışsa null).</summary>
    public StepInfo? StandaloneStep => _steps.Values.FirstOrDefault();

    /// <summary>Başlatma isteğinin doğrulaması (workflow'un ScheduleActivityTask komutuyla aynı kurallar); geçersizse neden.</summary>
    public static string? ValidateStandaloneActivity(StandaloneActivity activity, FlowMachineLimits? limits = null)
    {
        ArgumentNullException.ThrowIfNull(activity);
        var l = limits ?? FlowMachineLimits.Default;
        var a = activity.Attributes;
        bool Bad(Duration? d) => d is not null && (d.Seconds < 0 || d.Nanos < 0 || d.Nanos > 999_999_999 || d.Seconds > (long)l.MaxDuration.TotalSeconds);
        if (string.IsNullOrEmpty(a.ActivityId) || a.ActivityType is null || string.IsNullOrEmpty(a.ActivityType.Name))
        {
            return "ActivityId and ActivityType are required.";
        }
        if (string.IsNullOrEmpty(a.TaskQueue?.Name) || !Lanes.LanePartitions.IsValidName(a.TaskQueue.Name))
        {
            return "TaskQueue is required.";
        }
        if (Bad(a.ScheduleToCloseTimeout) || Bad(a.ScheduleToStartTimeout) || Bad(a.StartToCloseTimeout) || Bad(a.HeartbeatTimeout))
        {
            return "Activity timeouts must be between zero and the maximum duration.";
        }
        if (activity.StartDelay < TimeSpan.Zero || activity.StartDelay > l.MaxDuration)
        {
            return "StartDelay must be between zero and the maximum duration.";
        }
        if (Positive(a.StartToCloseTimeout) is null && Positive(a.ScheduleToCloseTimeout) is null)
        {
            return "StartToClose or ScheduleToClose timeout is required.";
        }
        if (ValidateRetryPolicy(a.RetryPolicy, l) is { } badRetry)
        {
            return badRetry;
        }
        if ((a.Input?.CalculateSize() ?? 0) > l.MaxPayloadBytes || (a.Header?.CalculateSize() ?? 0) > l.MaxPayloadBytes)
        {
            return "Input exceeds size limit.";
        }
        return null;
    }

    private void StartStandaloneActivity(StandaloneActivity activity, DateTimeOffset now)
    {
        Info.Kind = StandaloneActivityKind;
        Info.ExecutionTime = Timestamp.FromDateTimeOffset(now + activity.StartDelay);
        ScheduleStep(activity.Attributes, completedEventId: 0, now, activity.StartDelay);
    }

    /// <summary>
    /// Step'in sonuç olayları: workflow'da gelen kutusuna ya da journal'a (turn açılır); standalone activity'de journal'a
    /// ve yürütme kapanır.
    /// </summary>
    private void FinishStepEvents(DateTimeOffset now, params HistoryEvent[] events)
    {
        if (!IsStandaloneActivity)
        {
            AddExternal(now, events);
            return;
        }
        Append(events);
        CloseStandalone(events[^1], now);
    }

    private void CloseStandalone(HistoryEvent outcome, DateTimeOffset now)
    {
        var close = outcome.EventType switch
        {
            EventType.ActivityTaskCompleted => NewEvent(EventType.WorkflowExecutionCompleted, now),
            EventType.ActivityTaskCanceled => NewEvent(EventType.WorkflowExecutionCanceled, now),
            EventType.ActivityTaskTimedOut => NewEvent(EventType.WorkflowExecutionTimedOut, now),
            _ => NewEvent(EventType.WorkflowExecutionFailed, now),
        };
        WorkflowExecutionStatus status;
        switch (outcome.EventType)
        {
            case EventType.ActivityTaskCompleted:
                var result = outcome.ActivityTaskCompletedEventAttributes.Result;
                Info.ActivityOutcome = new ActivityExecutionOutcome { Result = result ?? new Temporalio.Api.Common.V1.Payloads() };
                // Kapanış olayı payload'ı tekrarlamaz: sonuç activity olayında ve ActivityOutcome'da.
                close.WorkflowExecutionCompletedEventAttributes = new WorkflowExecutionCompletedEventAttributes();
                status = WorkflowExecutionStatus.Completed;
                break;
            case EventType.ActivityTaskCanceled:
                var details = outcome.ActivityTaskCanceledEventAttributes.Details;
                Info.ActivityOutcome = new ActivityExecutionOutcome
                {
                    Failure = new Failure
                    {
                        Message = string.IsNullOrEmpty(Info.ActivityCanceledReason) ? "Activity canceled" : Info.ActivityCanceledReason,
                        CanceledFailureInfo = new CanceledFailureInfo { Details = details },
                    },
                    RetryState = RetryState.CancelRequested,
                };
                close.WorkflowExecutionCanceledEventAttributes = new WorkflowExecutionCanceledEventAttributes();
                status = WorkflowExecutionStatus.Canceled;
                break;
            case EventType.ActivityTaskTimedOut:
                var timedOut = outcome.ActivityTaskTimedOutEventAttributes;
                Info.ActivityOutcome = new ActivityExecutionOutcome { Failure = timedOut.Failure, RetryState = timedOut.RetryState };
                SetLastFailure(timedOut.Failure);
                close.WorkflowExecutionTimedOutEventAttributes = new WorkflowExecutionTimedOutEventAttributes { RetryState = timedOut.RetryState };
                status = WorkflowExecutionStatus.TimedOut;
                break;
            default:
                var failed = outcome.ActivityTaskFailedEventAttributes;
                Info.ActivityOutcome = new ActivityExecutionOutcome { Failure = failed.Failure, RetryState = failed.RetryState };
                SetLastFailure(failed.Failure);
                close.WorkflowExecutionFailedEventAttributes = new WorkflowExecutionFailedEventAttributes { RetryState = failed.RetryState };
                status = WorkflowExecutionStatus.Failed;
                break;
        }
        Append(close);
        Close(status, now);
    }

    /// <summary>Son denemenin hatası Describe'da son hata olarak görünür (Temporal gibi).</summary>
    private void SetLastFailure(Failure? failure)
    {
        if (Info.ActivityStep is { } step && failure is not null)
        {
            var last = failure.Clone();
            last.Cause = null;
            step.LastFailure = last;
        }
    }

    /// <summary>
    /// Standalone activity'ye iptal isteği (Temporal: RequestCancelActivityExecution). Başlamamışsa hemen iptal edilir;
    /// çalışıyorsa runner heartbeat'te iptal isteğini görür ve iptali bildirir. Tekrarlanan istek işlemsizdir.
    /// </summary>
    public FlowOpResult RequestCancelStandalone(string reason, string identity, DateTimeOffset now)
    {
        if (!IsRunning)
        {
            return FlowOpResult.Closed;
        }
        if (!IsStandaloneActivity || StandaloneStep is not { } step)
        {
            return FlowOpResult.Stale;
        }
        if (step.CancelRequestedEventId != 0)
        {
            return FlowOpResult.Ok;
        }
        if (!TextWithinLimits(reason, identity))
        {
            return FlowOpResult.Invalid;
        }
        Info.ActivityCanceledReason = reason;
        var requested = NewEvent(EventType.ActivityTaskCancelRequested, now);
        requested.ActivityTaskCancelRequestedEventAttributes = new ActivityTaskCancelRequestedEventAttributes { ScheduledEventId = step.ScheduledEventId };
        Append(requested);
        if (step.StartedTime is not null)
        {
            step.CancelRequestedEventId = requested.EventId;
            Pending.UpsertSteps.Add(step.ScheduledEventId);
            UpdateWaitReasons(now);
            return FlowOpResult.Ok;
        }
        if (step.RetryAt is not null)
        {
            LeaveBackoff(step);
        }
        var canceled = NewEvent(EventType.ActivityTaskCanceled, now);
        canceled.ActivityTaskCanceledEventAttributes = new ActivityTaskCanceledEventAttributes
        {
            LatestCancelRequestedEventId = requested.EventId,
            ScheduledEventId = step.ScheduledEventId,
            Identity = identity,
        };
        FinishStep(step, canceled, now);
        return FlowOpResult.Ok;
    }

    /// <summary>Sonlandırılan standalone activity'nin sonucu ve son step kaydı.</summary>
    private void TerminateStandaloneStep(string reason, DateTimeOffset now)
    {
        _ = now;
        if (StandaloneStep is { } step)
        {
            Info.ActivityStep = step.Clone();
        }
        Info.ActivityOutcome = new ActivityExecutionOutcome
        {
            Failure = new Failure { Message = string.IsNullOrEmpty(reason) ? "Activity terminated" : reason, TerminatedFailureInfo = new TerminatedFailureInfo() },
            RetryState = RetryState.NonRetryableFailure,
        };
    }
}
