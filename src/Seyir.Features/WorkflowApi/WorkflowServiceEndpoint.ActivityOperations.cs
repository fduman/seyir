using Grpc.Core;
using Seyir.Core.Flows;
using Temporalio.Api.WorkflowService.V1;

namespace Seyir.Features.WorkflowApi;

/// <summary>
/// Workflow activity'leri için operatör komutları (Temporal: PauseActivity, UnpauseActivity, ResetActivity,
/// UpdateActivityOptions). Run ID verilmemişse güncel run. Eşleşen bekleyen activity yoksa NotFound.
/// </summary>
public sealed partial class WorkflowServiceEndpoint
{
    public override Task<PauseActivityResponse> PauseActivity(PauseActivityRequest request, ServerCallContext context) =>
        RoutedAsync(context, () => PauseActivityLocalAsync(request, context), (client, options) => client.PauseActivityAsync(request, options));

    private async Task<PauseActivityResponse> PauseActivityLocalAsync(PauseActivityRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        var selector = request.ActivityCase switch
        {
            PauseActivityRequest.ActivityOneofCase.Id => new StepSelector(ActivityId: request.Id),
            PauseActivityRequest.ActivityOneofCase.Type => new StepSelector(ActivityType: request.Type),
            _ => default,
        };
        await ActivityOperationAsync(request.Namespace, request.Execution, selector,
            (m, now) => m.PauseSteps(selector, request.Identity, request.Reason, now), context);
        return new PauseActivityResponse();
    }

    public override Task<UnpauseActivityResponse> UnpauseActivity(UnpauseActivityRequest request, ServerCallContext context) =>
        RoutedAsync(context, () => UnpauseActivityLocalAsync(request, context), (client, options) => client.UnpauseActivityAsync(request, options));

    private async Task<UnpauseActivityResponse> UnpauseActivityLocalAsync(UnpauseActivityRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        var selector = request.ActivityCase switch
        {
            UnpauseActivityRequest.ActivityOneofCase.Id => new StepSelector(ActivityId: request.Id),
            UnpauseActivityRequest.ActivityOneofCase.Type => new StepSelector(ActivityType: request.Type),
            UnpauseActivityRequest.ActivityOneofCase.UnpauseAll when request.UnpauseAll => new StepSelector(All: true),
            _ => default,
        };
        var jitter = Jitter(request.Jitter);
        await ActivityOperationAsync(request.Namespace, request.Execution, selector,
            (m, now) => m.UnpauseSteps(selector, request.ResetAttempts, request.ResetHeartbeat, jitter, now), context);
        return new UnpauseActivityResponse();
    }

    public override Task<ResetActivityResponse> ResetActivity(ResetActivityRequest request, ServerCallContext context) =>
        RoutedAsync(context, () => ResetActivityLocalAsync(request, context), (client, options) => client.ResetActivityAsync(request, options));

    private async Task<ResetActivityResponse> ResetActivityLocalAsync(ResetActivityRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        var selector = request.ActivityCase switch
        {
            ResetActivityRequest.ActivityOneofCase.Id => new StepSelector(ActivityId: request.Id),
            ResetActivityRequest.ActivityOneofCase.Type => new StepSelector(ActivityType: request.Type),
            ResetActivityRequest.ActivityOneofCase.MatchAll when request.MatchAll => new StepSelector(All: true),
            _ => default,
        };
        var jitter = Jitter(request.Jitter);
        await ActivityOperationAsync(request.Namespace, request.Execution, selector,
            (m, now) => m.ResetSteps(selector, request.ResetHeartbeat, request.KeepPaused, jitter, request.RestoreOriginalOptions, now), context);
        return new ResetActivityResponse();
    }

    public override Task<UpdateActivityOptionsResponse> UpdateActivityOptions(UpdateActivityOptionsRequest request, ServerCallContext context) =>
        RoutedAsync(context, () => UpdateActivityOptionsLocalAsync(request, context), (client, options) => client.UpdateActivityOptionsAsync(request, options));

    private async Task<UpdateActivityOptionsResponse> UpdateActivityOptionsLocalAsync(UpdateActivityOptionsRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        var selector = request.ActivityCase switch
        {
            UpdateActivityOptionsRequest.ActivityOneofCase.Id => new StepSelector(ActivityId: request.Id),
            UpdateActivityOptionsRequest.ActivityOneofCase.Type => new StepSelector(ActivityType: request.Type),
            UpdateActivityOptionsRequest.ActivityOneofCase.MatchAll when request.MatchAll => new StepSelector(All: true),
            _ => default,
        };
        Require(request.RestoreOriginal || request.UpdateMask?.Paths.Count > 0, "UpdateMask is required.");
        RequireValidPriority(request.ActivityOptions?.Priority);
        IReadOnlyList<string> mask = request.UpdateMask?.Paths.ToList() ?? [];
        Temporalio.Api.Activity.V1.ActivityOptions? updated = null;
        await ActivityOperationAsync(request.Namespace, request.Execution, selector,
            (m, now) => m.UpdateStepOptions(selector, request.ActivityOptions, mask, request.RestoreOriginal, now, out updated), context);
        return new UpdateActivityOptionsResponse { ActivityOptions = updated };
    }

    private async ValueTask ActivityOperationAsync(string ns, Temporalio.Api.Common.V1.WorkflowExecution? execution, StepSelector selector,
        Func<FlowMachine, DateTimeOffset, FlowOpResult> op, ServerCallContext context)
    {
        Require(!selector.IsEmpty, "Activity id, type or match-all is required.");
        var result = await UpdateExecutionAsync(ns, execution, "", op, context);
        switch (result.Status)
        {
            case FlowCallStatus.Ok:
                return;
            case FlowCallStatus.Stale:
                throw new RpcException(new Status(StatusCode.NotFound, "activity not found"));
            case FlowCallStatus.Invalid:
                throw new RpcException(new Status(StatusCode.InvalidArgument, "Invalid activity options, or reason or identity exceeds size limit."));
            default:
                throw ExecutionFailure(result.Status);
        }
    }

    private static TimeSpan Jitter(Google.Protobuf.WellKnownTypes.Duration? jitter)
    {
        var value = jitter?.ToTimeSpan() ?? TimeSpan.Zero;
        Require(value >= TimeSpan.Zero, "Jitter must not be negative.");
        return value;
    }
}
