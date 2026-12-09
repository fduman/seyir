using Seyir.Protocol.Persistence;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.WorkflowService.V1;

namespace Seyir.Core.Flows;

/// <summary>Batch işinin başlatılması (Temporal: StartBatchOperationRequest).</summary>
/// <param name="Request">Doğrulanmış istek; hedef listesi <c>target_executions</c>'ta.</param>
/// <param name="TotalEstimate">Sorgulu işte başlangıçtaki sayım, hedef listesinde liste uzunluğu.</param>
public sealed record BatchStart(StartBatchOperationRequest Request, long TotalEstimate);

/// <summary>
/// Batch işi (Temporal: <c>temporal-sys-batch-workflow</c>): turn'süz bir flow. Hedeflere işlem uygulamak flow'un
/// işi değildir; düğümdeki yürütücü bunu var olan API işleyicileriyle yapar ve ilerlemeyi bu flow'a yazar (bkz.
/// docs/plan-batch.md). Journal'a başlangıç ve kapanış dışında olay yazılmaz.
/// </summary>
public sealed partial class FlowMachine
{
    public const string BatchFlowPrefix = "\u001Fbatch\u001F";

    public const int BatchKind = 3;

    /// <summary>Durumda tutulan son hata sayısı.</summary>
    public const int BatchRecentErrors = 10;

    public static string BatchFlowId(string jobId) => BatchFlowPrefix + jobId;

    public static bool IsBatchFlowId(string flowId) => flowId.StartsWith(BatchFlowPrefix, StringComparison.Ordinal);

    public static string BatchJobIdOf(string flowId) => IsBatchFlowId(flowId) ? flowId[BatchFlowPrefix.Length..] : flowId;

    public bool IsBatch => Info.Kind == BatchKind;

    private void StartBatch(BatchStart start)
    {
        Info.Kind = BatchKind;
        Info.Batch = new BatchState { Request = start.Request, TotalEstimate = start.TotalEstimate };
    }
}

/// <summary>Batch işlem türleri: isteğin oneof dalından API enum'u ve Temporal'ın memo adı.</summary>
public static class BatchOperationKinds
{
    /// <summary>Görünürlük kaydının memo anahtarları (Temporal: batcher.BatchOperationTypeMemo ...).</summary>
    public const string TypeMemoKey = "batch_operation_type";

    public const string ReasonMemoKey = "batch_operation_reason";

    public const string QueryMemoKey = "batch_operation_visibility_query";

    /// <summary>İşlemin API türü ve memo adı; bilinmeyen dalda (<see cref="BatchOperationType.Unspecified"/>, "").</summary>
    public static (BatchOperationType Type, string Name) Of(StartBatchOperationRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);
        return request.OperationCase switch
        {
            StartBatchOperationRequest.OperationOneofCase.TerminationOperation => (BatchOperationType.TerminateWorkflow, "terminate"),
            StartBatchOperationRequest.OperationOneofCase.CancellationOperation => (BatchOperationType.CancelWorkflow, "cancel"),
            StartBatchOperationRequest.OperationOneofCase.SignalOperation => (BatchOperationType.SignalWorkflow, "signal"),
            StartBatchOperationRequest.OperationOneofCase.DeletionOperation => (BatchOperationType.DeleteWorkflow, "delete"),
            StartBatchOperationRequest.OperationOneofCase.ResetOperation => (BatchOperationType.ResetWorkflow, "reset"),
            StartBatchOperationRequest.OperationOneofCase.UpdateWorkflowOptionsOperation => (BatchOperationType.UpdateWorkflowExecutionOptions, "update_options"),
            StartBatchOperationRequest.OperationOneofCase.UnpauseActivitiesOperation => (BatchOperationType.UnpauseActivity, "unpause_activities"),
            StartBatchOperationRequest.OperationOneofCase.ResetActivitiesOperation => (BatchOperationType.ResetActivity, "reset_activities"),
            StartBatchOperationRequest.OperationOneofCase.UpdateActivityOptionsOperation => (BatchOperationType.UpdateActivityOptions, "update_activity_options"),
            StartBatchOperationRequest.OperationOneofCase.CancelActivitiesOperation => (BatchOperationType.CancelActivity, "cancel_activities"),
            StartBatchOperationRequest.OperationOneofCase.TerminateActivitiesOperation => (BatchOperationType.TerminateActivity, "terminate_activities"),
            StartBatchOperationRequest.OperationOneofCase.DeleteActivitiesOperation => (BatchOperationType.DeleteActivity, "delete_activities"),
            _ => (BatchOperationType.Unspecified, ""),
        };
    }

    /// <summary>Memo adından API türü (liste için); bilinmeyen ad <see cref="BatchOperationType.Unspecified"/>.</summary>
    public static BatchOperationType FromName(string name) => name switch
    {
        "terminate" => BatchOperationType.TerminateWorkflow,
        "cancel" => BatchOperationType.CancelWorkflow,
        "signal" => BatchOperationType.SignalWorkflow,
        "delete" => BatchOperationType.DeleteWorkflow,
        "reset" => BatchOperationType.ResetWorkflow,
        "update_options" => BatchOperationType.UpdateWorkflowExecutionOptions,
        "unpause_activities" => BatchOperationType.UnpauseActivity,
        "reset_activities" => BatchOperationType.ResetActivity,
        "update_activity_options" => BatchOperationType.UpdateActivityOptions,
        "cancel_activities" => BatchOperationType.CancelActivity,
        "terminate_activities" => BatchOperationType.TerminateActivity,
        "delete_activities" => BatchOperationType.DeleteActivity,
        _ => BatchOperationType.Unspecified,
    };

    /// <summary>İşlem standalone activity'leri mi hedefliyor (sorgu activity bölümünde çalışır).</summary>
    public static bool TargetsStandaloneActivities(StartBatchOperationRequest request) =>
        request?.OperationCase is StartBatchOperationRequest.OperationOneofCase.CancelActivitiesOperation
            or StartBatchOperationRequest.OperationOneofCase.TerminateActivitiesOperation
            or StartBatchOperationRequest.OperationOneofCase.DeleteActivitiesOperation;
}
