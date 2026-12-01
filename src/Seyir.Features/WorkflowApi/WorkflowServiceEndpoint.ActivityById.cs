using Grpc.Core;
using Seyir.Core;
using Seyir.Core.Flows;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Common.V1;
using Temporalio.Api.WorkflowService.V1;

namespace Seyir.Features.WorkflowApi;

/// <summary>
/// Activity'nin task token yerine kimlikle tamamlanması (Temporal: ...ById; SDK'larda async activity handle'ı
/// workflow ID + run ID + activity ID ile). Run ID verilmemişse güncel run. Step kimliğiyle aynı işlemde bulunur ve
/// güncel denemesi tamamlanır. Temporal'dan farkı: CompletedById başlamamış (hiç dağıtılmamış ya da yeniden deneme
/// beklemesindeki) activity'yi reddeder (NotFound); Temporal yalnızca burada started olayını kendisi yazıp tamamlar.
/// Failed, Canceled ve Heartbeat ById Temporal'da da başlamamış activity için NotFound döner.
/// </summary>
public sealed partial class WorkflowServiceEndpoint
{
    public override Task<RespondActivityTaskCompletedByIdResponse> RespondActivityTaskCompletedById(RespondActivityTaskCompletedByIdRequest request, ServerCallContext context) =>
        RoutedAsync(context, () => RespondActivityTaskCompletedByIdLocalAsync(request, context), (client, options) => client.RespondActivityTaskCompletedByIdAsync(request, options));

    private async Task<RespondActivityTaskCompletedByIdResponse> RespondActivityTaskCompletedByIdLocalAsync(RespondActivityTaskCompletedByIdRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        await UpdateStepByIdAsync(request.Namespace, request.WorkflowId, request.RunId, request.ActivityId, request.Identity,
            (m, step, now) => m.CompleteStep(step.ScheduledEventId, request.Result, request.Identity, now, step.Attempt), context);
        return new RespondActivityTaskCompletedByIdResponse();
    }

    public override Task<RespondActivityTaskFailedByIdResponse> RespondActivityTaskFailedById(RespondActivityTaskFailedByIdRequest request, ServerCallContext context) =>
        RoutedAsync(context, () => RespondActivityTaskFailedByIdLocalAsync(request, context), (client, options) => client.RespondActivityTaskFailedByIdAsync(request, options));

    private async Task<RespondActivityTaskFailedByIdResponse> RespondActivityTaskFailedByIdLocalAsync(RespondActivityTaskFailedByIdRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        await UpdateStepByIdAsync(request.Namespace, request.WorkflowId, request.RunId, request.ActivityId, request.Identity,
            (m, step, now) => m.FailStep(step.ScheduledEventId, request.Failure ?? new Temporalio.Api.Failure.V1.Failure(), request.Identity, now,
                step.Attempt, request.LastHeartbeatDetails), context);
        return new RespondActivityTaskFailedByIdResponse();
    }

    public override Task<RespondActivityTaskCanceledByIdResponse> RespondActivityTaskCanceledById(RespondActivityTaskCanceledByIdRequest request, ServerCallContext context) =>
        RoutedAsync(context, () => RespondActivityTaskCanceledByIdLocalAsync(request, context), (client, options) => client.RespondActivityTaskCanceledByIdAsync(request, options));

    private async Task<RespondActivityTaskCanceledByIdResponse> RespondActivityTaskCanceledByIdLocalAsync(RespondActivityTaskCanceledByIdRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        await UpdateStepByIdAsync(request.Namespace, request.WorkflowId, request.RunId, request.ActivityId, request.Identity,
            (m, step, now) => m.CancelStep(step.ScheduledEventId, request.Details, request.Identity, now, step.Attempt), context);
        return new RespondActivityTaskCanceledByIdResponse();
    }

    public override Task<RecordActivityTaskHeartbeatByIdResponse> RecordActivityTaskHeartbeatById(RecordActivityTaskHeartbeatByIdRequest request, ServerCallContext context) =>
        RoutedAsync(context, () => RecordActivityTaskHeartbeatByIdLocalAsync(request, context), (client, options) => client.RecordActivityTaskHeartbeatByIdAsync(request, options));

    private async Task<RecordActivityTaskHeartbeatByIdResponse> RecordActivityTaskHeartbeatByIdLocalAsync(RecordActivityTaskHeartbeatByIdRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        StepHeartbeatSignal signal = default;
        var status = await UpdateStepByIdCoreAsync(request.Namespace, request.WorkflowId, request.RunId, request.ActivityId, request.Identity,
            (m, step, now) => m.RecordStepHeartbeat(step.ScheduledEventId, request.Details, now, out signal, step.Attempt), context);
        return status switch
        {
            FlowCallStatus.Ok => new RecordActivityTaskHeartbeatByIdResponse { CancelRequested = signal.CancelRequested, ActivityPaused = signal.Paused, ActivityReset = signal.Reset },
            FlowCallStatus.Invalid => throw new RpcException(new Status(StatusCode.InvalidArgument, "Heartbeat details exceed size limit.")),
            _ => throw TaskFailure(status, "Activity task"),
        };
    }

    private async ValueTask UpdateStepByIdAsync(string ns, string workflowId, string runId, string activityId, string identity,
        Func<FlowMachine, StepInfo, DateTimeOffset, FlowOpResult> op, ServerCallContext context)
    {
        var status = await UpdateStepByIdCoreAsync(ns, workflowId, runId, activityId, identity, op, context);
        if (status != FlowCallStatus.Ok)
        {
            throw TaskFailure(status, "Activity task");
        }
    }

    private async ValueTask<FlowCallStatus> UpdateStepByIdCoreAsync(string ns, string workflowId, string runId, string activityId,
        string identity, Func<FlowMachine, StepInfo, DateTimeOffset, FlowOpResult> op, ServerCallContext context)
    {
        RequireIdentity(identity);
        Require(!string.IsNullOrEmpty(activityId), "ActivityId is required.");
        // Workflow kimliği boşsa hedef standalone activity'dir (Temporal: run ID o zaman activity'nin run'ı).
        string flowId = string.IsNullOrEmpty(workflowId) ? FlowMachine.ActivityFlowId(activityId) : workflowId;
        var realm = await RealmAsync(ns, context);
        var engine = await EngineAsync(realm, flowId, context);
        var flow = await ResolveRunAsync(engine, realm, new WorkflowExecution { WorkflowId = flowId, RunId = runId ?? "" }, context,
            standalone: string.IsNullOrEmpty(workflowId));
        var result = await engine.UpdateAsync(flow, (m, now) =>
            m.Steps.Values.FirstOrDefault(s => s.ActivityId == activityId) is { } step ? op(m, step, now) : FlowOpResult.Stale,
            context.CancellationToken);
        return result.Status;
    }
}
