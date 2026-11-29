using Google.Protobuf.WellKnownTypes;
using Seyir.Core.Flows;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Common.V1;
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
    public static DescribeWorkflowExecutionResponse Of(FlowMachine m)
    {
        ArgumentNullException.ThrowIfNull(m);
        var info = m.Info;
        var execution = new WorkflowExecution { WorkflowId = info.FlowId, RunId = info.RunId };
        var taskQueue = new Temporalio.Api.TaskQueue.V1.TaskQueue { Name = info.TaskQueue, Kind = TaskQueueKind.Normal };
        var executionInfo = new WorkflowExecutionInfo
        {
            Execution = execution,
            Type = new WorkflowType { Name = info.WorkflowType },
            StartTime = info.StartTime,
            ExecutionTime = info.ExecutionTime ?? info.StartTime,
            CloseTime = info.CloseTime,
            Status = (WorkflowExecutionStatus)info.Status,
            HistoryLength = m.NextEventId - 1,
            HistorySizeBytes = info.HistorySizeBytes,
            TaskQueue = info.TaskQueue,
            Memo = info.Memo ?? new Memo(),
            SearchAttributes = info.SearchAttributes ?? new SearchAttributes(),
            FirstRunId = string.IsNullOrEmpty(info.FirstRunId) ? info.RunId : info.FirstRunId,
            RootExecution = execution,
        };
        if (!string.IsNullOrEmpty(info.ParentFlowId))
        {
            executionInfo.ParentNamespaceId = info.ParentRealmId;
            executionInfo.ParentExecution = new WorkflowExecution { WorkflowId = info.ParentFlowId, RunId = info.ParentRunId };
        }
        if (info.CloseTime is not null)
        {
            var duration = info.CloseTime.ToDateTimeOffset() - info.StartTime.ToDateTimeOffset();
            executionInfo.ExecutionDuration = Duration.FromTimeSpan(duration > TimeSpan.Zero ? duration : TimeSpan.Zero); // saat geri gittiyse
        }

        var response = new DescribeWorkflowExecutionResponse
        {
            ExecutionConfig = new WorkflowExecutionConfig
            {
                TaskQueue = taskQueue,
                WorkflowRunTimeout = info.RunTimeout,
                WorkflowExecutionTimeout = info.ExecutionTimeout,
                DefaultWorkflowTaskTimeout = info.TurnTimeout,
            },
            WorkflowExecutionInfo = executionInfo,
            WorkflowExtendedInfo = new WorkflowExecutionExtendedInfo
            {
                CancelRequested = info.CancelRequested,
                OriginalStartTime = info.StartTime,
                ExecutionExpirationTime = info.ExecutionExpirationTime,
                RunExpirationTime = RunExpiration(info),
            },
        };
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

    private static PendingActivityInfo PendingActivity(StepInfo step)
    {
        var scheduled = step.Scheduled;
        var pending = new PendingActivityInfo
        {
            ActivityId = step.ActivityId,
            ActivityType = scheduled.ActivityType,
            State = step.CancelRequestedEventId != 0 ? PendingActivityState.CancelRequested
                : step.StartedTime is not null ? PendingActivityState.Started
                : PendingActivityState.Scheduled,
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
