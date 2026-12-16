using Google.Protobuf.WellKnownTypes;
using Seyir.Core.Flows;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.Workflow.V1;
using Temporalio.Api.WorkflowService.V1;

namespace Seyir.Features.WorkflowApi;

/// <summary>
/// DescribeWorkflowExecution yanıtı (Temporal: mutable state'in özeti): çalıştırma bilgisi, yapılandırma, bekleyen
/// activity'ler ve bekleyen workflow task. Kapanmış çalıştırmada bekleyen iş gösterilmez (Temporal kapanıştan sonra
/// kalan kayıtları da döner; Seyir'de kapanıştan sonra kalan step kayıtları artık geçerli değildir).
/// Yanıt makinenin alt mesajlarını kopyalamadan paylaşır: makine bu mesajları yerinde değiştirmez, yalnızca değiştirir
/// (yeni nesne atar); bu kural değişirse burada Clone gerekir.
/// </summary>
internal static class FlowDescription
{
    /// <param name="blocked">Nexus hedefinin (endpoint kimliği) devre kesicisi kapalı değil mi; null ise hiçbiri.</param>
    public static DescribeWorkflowExecutionResponse Of(FlowMachine m, Func<string, bool>? blocked = null)
    {
        ArgumentNullException.ThrowIfNull(m);
        var info = m.Info;
        var taskQueue = new Temporalio.Api.TaskQueue.V1.TaskQueue { Name = info.TaskQueue, Kind = TaskQueueKind.Normal };
        var executionInfo = FlowExecutionInfo.Of(m);
        executionInfo.Priority = info.Priority;

        var response = new DescribeWorkflowExecutionResponse
        {
            ExecutionConfig = new WorkflowExecutionConfig
            {
                TaskQueue = taskQueue,
                WorkflowRunTimeout = info.RunTimeout,
                WorkflowExecutionTimeout = info.ExecutionTimeout,
                DefaultWorkflowTaskTimeout = info.TurnTimeout,
                UserMetadata = info.UserMetadata,
            },
            WorkflowExecutionInfo = executionInfo,
            WorkflowExtendedInfo = new WorkflowExecutionExtendedInfo
            {
                CancelRequested = info.CancelRequested,
                OriginalStartTime = info.StartTime,
                ExecutionExpirationTime = info.ExecutionExpirationTime,
                RunExpirationTime = RunExpiration(info),
                ResetRunId = info.ResetRunId,
                PauseInfo = FlowMachine.PauseInfoOf(info),
                PropagatedNexusSerializationContext = info.NexusSerializationContext,
            },
        };
        // Linklerdeki istek kimliği başvuruları bununla olaya çevrilir (Temporal: request_id_infos).
        if (info.CreateRequestId.Length > 0)
        {
            response.WorkflowExtendedInfo.RequestIdInfos[info.CreateRequestId] = new RequestIdInfo { EventType = EventType.WorkflowExecutionStarted, EventId = 1 };
        }
        foreach (var attached in info.AttachedRequests)
        {
            response.WorkflowExtendedInfo.RequestIdInfos[attached.RequestId] = new RequestIdInfo
            {
                // Reset run'ında 1: workflow'u başlatan istek.
                EventType = attached.EventId == 1 ? EventType.WorkflowExecutionStarted : EventType.WorkflowExecutionOptionsUpdated,
                EventId = attached.EventId,
                Buffered = attached.EventId == 0,
            };
        }
        // Kapanıştan sonra da: sonucun teslim edilip edilmediği ancak o zaman bellidir.
        foreach (var callback in m.Callbacks.Values.OrderBy(c => c.Index))
        {
            response.Callbacks.Add(CallbackOf(callback));
        }
        if (!m.IsRunning)
        {
            return response;
        }

        foreach (var step in m.Steps.Values.OrderBy(s => s.ScheduledEventId))
        {
            response.PendingActivities.Add(PendingActivity(step));
        }
        foreach (var child in m.Links.Values.Where(l => l.Kind == LinkKind.Child).OrderBy(l => l.InitiatedEventId))
        {
            response.PendingChildren.Add(new PendingChildExecutionInfo
            {
                WorkflowId = child.Execution.WorkflowId,
                RunId = child.StartedRunId,
                WorkflowTypeName = child.WorkflowType,
                InitiatedId = child.InitiatedEventId,
                ParentClosePolicy = (ParentClosePolicy)child.ParentClosePolicy,
            });
        }
        foreach (var operation in m.NexusOperations.Values.OrderBy(o => o.ScheduledEventId))
        {
            response.PendingNexusOperations.Add(NexusOperation(operation, blocked?.Invoke(operation.EndpointId) == true));
        }
        if (info.Turn is { } turn)
        {
            response.PendingWorkflowTask = new PendingWorkflowTaskInfo
            {
                State = turn.StartedEventId > 0 ? PendingWorkflowTaskState.Started : PendingWorkflowTaskState.Scheduled,
                ScheduledTime = turn.ScheduledTime,
                OriginalScheduledTime = turn.ScheduledTime,
                StartedTime = turn.StartedEventId > 0 ? turn.StartedTime : null,
                Attempt = turn.Attempt,
            };
        }
        return response;
    }

    private const string BreakerOpen = "The circuit breaker is open.";

    /// <summary>Deneme sayıları biten denemelerdir (Temporal); Seyir'in kaydı sürmekte olanı da sayar.</summary>
    private static PendingNexusOperationInfo NexusOperation(NexusOperationInfo o, bool breakerOpen)
    {
        bool blocked = breakerOpen && o.State == NexusOperationState.Scheduled;
        return new PendingNexusOperationInfo
        {
            Endpoint = o.Endpoint,
            Service = o.Service,
            Operation = o.Operation,
#pragma warning disable CS0612 // eski istemciler jetonu bu alandan okur (Temporal da ikisini doldurur)
            OperationId = o.OperationToken,
#pragma warning restore CS0612
            OperationToken = o.OperationToken,
            ScheduledEventId = o.ScheduledEventId,
            ScheduleToCloseTimeout = o.ScheduleToCloseTimeout,
            ScheduleToStartTimeout = o.ScheduleToStartTimeout,
            StartToCloseTimeout = o.StartToCloseTimeout,
            ScheduledTime = o.ScheduledTime,
            State = o.State switch
            {
                NexusOperationState.BackingOff => PendingNexusOperationState.BackingOff,
                NexusOperationState.Started => PendingNexusOperationState.Started,
                _ => blocked ? PendingNexusOperationState.Blocked : PendingNexusOperationState.Scheduled,
            },
            BlockedReason = blocked ? BreakerOpen : "",
            Attempt = o.State == NexusOperationState.Scheduled ? o.Attempt - 1 : o.Attempt,
            LastAttemptCompleteTime = o.LastAttemptCompleteTime,
            LastAttemptFailure = o.LastAttemptFailure,
            NextAttemptScheduleTime = o.NextAttemptTime,
            CancellationInfo = o.Cancellation is { } c ? Cancellation(c, breakerOpen) : null,
        };
    }

    private static NexusOperationCancellationInfo Cancellation(NexusCancellation c, bool breakerOpen)
    {
        bool blocked = breakerOpen && c.State == NexusCancellationState.Scheduled;
        return new NexusOperationCancellationInfo
        {
            RequestedTime = c.RequestedTime,
            State = c.State switch
            {
                NexusCancellationState.Scheduled => blocked ? NexusOperationCancellationState.Blocked : NexusOperationCancellationState.Scheduled,
                NexusCancellationState.BackingOff => NexusOperationCancellationState.BackingOff,
                NexusCancellationState.Succeeded => NexusOperationCancellationState.Succeeded,
                NexusCancellationState.Failed => NexusOperationCancellationState.Failed,
                _ => NexusOperationCancellationState.Unspecified, // işlem başlayınca gönderilecek
            },
            BlockedReason = blocked ? BreakerOpen : "",
            Attempt = c.State == NexusCancellationState.Scheduled ? c.Attempt - 1 : c.Attempt,
            LastAttemptCompleteTime = c.LastAttemptCompleteTime,
            LastAttemptFailure = c.LastAttemptFailure,
            NextAttemptScheduleTime = c.NextAttemptTime,
        };
    }

    private static CallbackInfo CallbackOf(CompletionCallbackInfo c) => new()
    {
        Callback = c.Callback,
        Trigger = new CallbackInfo.Types.Trigger { WorkflowClosed = new CallbackInfo.Types.WorkflowClosed() },
        RegistrationTime = c.RegistrationTime,
        State = c.State switch
        {
            CompletionCallbackState.Scheduled => CallbackState.Scheduled,
            CompletionCallbackState.BackingOff => CallbackState.BackingOff,
            CompletionCallbackState.Succeeded => CallbackState.Succeeded,
            CompletionCallbackState.Failed => CallbackState.Failed,
            _ => CallbackState.Standby,
        },
        Attempt = c.State == CompletionCallbackState.Scheduled ? c.Attempt - 1 : c.Attempt,
        LastAttemptCompleteTime = c.LastAttemptCompleteTime,
        LastAttemptFailure = c.LastAttemptFailure,
        NextAttemptScheduleTime = c.NextAttemptTime,
    };

    /// <summary>Run'ın bitişi: fiilî başlangıç + run süresi, zincirin bitişini aşamaz.</summary>
    private static Timestamp? RunExpiration(FlowInfo info)
    {
        DateTimeOffset? end = info.RunTimeout is { } run && run.ToTimeSpan() > TimeSpan.Zero
            ? (info.ExecutionTime ?? info.StartTime).ToDateTimeOffset() + run.ToTimeSpan()
            : null;
        if (info.ExecutionExpirationTime?.ToDateTimeOffset() is { } chainEnd && (end is null || chainEnd < end))
        {
            end = chainEnd;
        }
        return end is { } e ? Timestamp.FromDateTimeOffset(e) : null;
    }

    internal static PendingActivityInfo PendingActivity(StepInfo step)
    {
        var scheduled = step.Scheduled;
        var pending = new PendingActivityInfo
        {
            ActivityId = step.ActivityId,
            ActivityType = scheduled.ActivityType,
            State = step.CancelRequestedEventId != 0 ? PendingActivityState.CancelRequested
                : step.Paused ? step.StartedTime is not null ? PendingActivityState.PauseRequested : PendingActivityState.Paused
                : step.StartedTime is not null ? PendingActivityState.Started
                : PendingActivityState.Scheduled,
            Paused = step.Paused,
            PauseInfo = step.PauseInfo,
            ActivityOptions = FlowMachine.OptionsOf(scheduled),
            HeartbeatDetails = step.HeartbeatDetails,
            LastHeartbeatTime = step.LastHeartbeatTime,
            LastStartedTime = step.StartedTime,
            Attempt = step.Attempt,
            MaximumAttempts = scheduled.RetryPolicy?.MaximumAttempts ?? 0,
            ScheduledTime = step.ScheduledTime,
            LastFailure = step.LastFailure,
            LastWorkerIdentity = step.StartedTime is not null ? step.Identity : step.LastWorkerIdentity,
            NextAttemptScheduleTime = step.RetryAt,
            Priority = scheduled.Priority,
        };
        if (scheduled.ScheduleToCloseTimeout is { } toClose && toClose.ToTimeSpan() > TimeSpan.Zero)
        {
            pending.ExpirationTime = Timestamp.FromDateTimeOffset(step.ScheduledTime.ToDateTimeOffset() + toClose.ToTimeSpan());
        }
        return pending;
    }
}
