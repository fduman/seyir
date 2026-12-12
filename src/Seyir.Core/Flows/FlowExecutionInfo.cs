using Google.Protobuf.WellKnownTypes;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.Workflow.V1;

namespace Seyir.Core.Flows;

/// <summary>
/// Run'ın <c>WorkflowExecutionInfo</c>'su (DescribeWorkflowExecution ve görünürlük listesi aynı alanları döner).
/// Yanıt makinenin alt mesajlarını kopyalamadan paylaşır: makine bu mesajları yerinde değiştirmez, yalnızca yeni
/// nesne atar.
/// </summary>
public static class FlowExecutionInfo
{
    public static WorkflowExecutionInfo Of(FlowMachine m)
    {
        ArgumentNullException.ThrowIfNull(m);
        return Of(m.Info, m.NextEventId);
    }

    /// <param name="nextEventId">Sonraki olay kimliği (geçmiş uzunluğu = bu - 1).</param>
    public static WorkflowExecutionInfo Of(Protocol.Persistence.FlowInfo info, long nextEventId)
    {
        ArgumentNullException.ThrowIfNull(info);
        var execution = new WorkflowExecution { WorkflowId = info.FlowId, RunId = info.RunId };
        var executionInfo = new WorkflowExecutionInfo
        {
            Execution = execution,
            Type = new WorkflowType { Name = info.WorkflowType },
            StartTime = info.StartTime,
            ExecutionTime = info.ExecutionTime ?? info.StartTime,
            CloseTime = info.CloseTime,
            // Duraklatılmış run içeride çalışıyor sayılır; dışarıya (describe, görünürlük) PAUSED görünür (Temporal ile aynı).
            Status = info.Pause is not null && info.Status == (int)WorkflowExecutionStatus.Running
                ? WorkflowExecutionStatus.Paused
                : (WorkflowExecutionStatus)info.Status,
            HistoryLength = nextEventId - 1,
            HistorySizeBytes = info.HistorySizeBytes,
            StateTransitionCount = info.StateTransitionCount,
            TaskQueue = info.TaskQueue,
            Memo = info.Memo ?? new Memo(),
            SearchAttributes = info.SearchAttributes ?? new SearchAttributes(),
            FirstRunId = info.FirstRunId,
            RootExecution = string.IsNullOrEmpty(info.RootFlowId)
                ? execution
                : new WorkflowExecution { WorkflowId = info.RootFlowId, RunId = info.RootRunId },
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

        return executionInfo;
    }
}
