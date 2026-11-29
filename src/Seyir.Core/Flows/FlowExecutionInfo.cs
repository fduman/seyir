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
        var info = m.Info;
        var execution = new WorkflowExecution { WorkflowId = info.FlowId, RunId = info.RunId };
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

        return executionInfo;
    }
}
