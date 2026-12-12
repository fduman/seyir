using System.Text;
using Grpc.Core;
using Seyir.Core.Flows;
using Temporalio.Api.Common.V1;
using Temporalio.Api.WorkflowService.V1;

namespace Seyir.Features.WorkflowApi;

/// <summary>
/// Workflow duraklatma (Temporal: PauseWorkflowExecution, UnpauseWorkflowExecution; deneysel). Run ID verilmemişse güncel
/// run. Hata kodları Temporal'ınkiyle aynı: kapanmış run NotFound ("workflow execution already completed"), zaten
/// duraklatılmış ya da duraklatılmamış run FailedPrecondition. Temporal'da özellik bayrağı (<c>frontend.WorkflowPauseEnabled</c>)
/// varsayılan kapalıdır; Seyir'de her zaman açıktır.
/// </summary>
public sealed partial class WorkflowServiceEndpoint
{
    /// <summary>Neden, kimlik ve istek kimliğinin bayt sınırı (Temporal: limit.maxIDLength).</summary>
    public const int MaxPauseFieldBytes = 1000;

    public override Task<PauseWorkflowExecutionResponse> PauseWorkflowExecution(PauseWorkflowExecutionRequest request, ServerCallContext context) =>
        RoutedAsync(context, () => PauseLocalAsync(request, context), (client, options) => client.PauseWorkflowExecutionAsync(request, options));

    private async Task<PauseWorkflowExecutionResponse> PauseLocalAsync(PauseWorkflowExecutionRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        CheckPauseFields(request.Reason, request.Identity, request.RequestId);
        var result = await UpdateExecutionAsync(request.Namespace, new WorkflowExecution { WorkflowId = request.WorkflowId, RunId = request.RunId }, "",
            (m, now) => m.PauseWorkflow(request.Identity, request.Reason, request.RequestId, now), context);
        return result.Status switch
        {
            FlowCallStatus.Ok => new PauseWorkflowExecutionResponse(),
            FlowCallStatus.Stale => throw new RpcException(new Status(StatusCode.FailedPrecondition, "workflow is already paused.")),
            FlowCallStatus.Invalid => throw new RpcException(new Status(StatusCode.NotFound, "workflow execution not found")),
            _ => throw ExecutionFailure(result.Status),
        };
    }

    public override Task<UnpauseWorkflowExecutionResponse> UnpauseWorkflowExecution(UnpauseWorkflowExecutionRequest request, ServerCallContext context) =>
        RoutedAsync(context, () => UnpauseLocalAsync(request, context), (client, options) => client.UnpauseWorkflowExecutionAsync(request, options));

    private async Task<UnpauseWorkflowExecutionResponse> UnpauseLocalAsync(UnpauseWorkflowExecutionRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        CheckPauseFields(request.Reason, request.Identity, request.RequestId);
        var result = await UpdateExecutionAsync(request.Namespace, new WorkflowExecution { WorkflowId = request.WorkflowId, RunId = request.RunId }, "",
            (m, now) => m.UnpauseWorkflow(request.Identity, request.Reason, request.RequestId, now), context);
        return result.Status switch
        {
            FlowCallStatus.Ok => new UnpauseWorkflowExecutionResponse(),
            FlowCallStatus.Stale => throw new RpcException(new Status(StatusCode.FailedPrecondition, "workflow is not paused.")),
            FlowCallStatus.Invalid => throw new RpcException(new Status(StatusCode.NotFound, "workflow execution not found")),
            _ => throw ExecutionFailure(result.Status),
        };
    }

    private static void CheckPauseFields(string reason, string identity, string requestId)
    {
        Require(Encoding.UTF8.GetByteCount(reason) <= MaxPauseFieldBytes, "reason is too long.");
        Require(Encoding.UTF8.GetByteCount(requestId) <= MaxPauseFieldBytes, "request id is too long.");
        Require(Encoding.UTF8.GetByteCount(identity) <= MaxPauseFieldBytes, "identity is too long.");
    }
}
