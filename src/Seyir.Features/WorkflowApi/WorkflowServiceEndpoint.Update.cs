using Grpc.Core;
using Seyir.Core;
using Seyir.Core.Flows;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.ErrorDetails.V1;
using Temporalio.Api.Update.V1;
using Temporalio.Api.WorkflowService.V1;

namespace Seyir.Features.WorkflowApi;

/// <summary>
/// Update (Temporal: UpdateWorkflowExecution ve PollWorkflowExecutionUpdate). İstek flow'un sahibinde bellekte kabul
/// edilir ve bir turn'le runner'a mesaj olarak gider (bekleyen turn yoksa spekülatif turn, Temporal gibi).
/// Çağıran istediği aşamayı (kabul ya da sonuç) en fazla 20 saniye bekler; süre dolunca ulaşılan aşamayla boş yanıt
/// alır ve yeniden sorar (Temporal: LongPollExpirationInterval). Run continue-as-new ile kapanırken bekleyen update
/// (run ID'si verilmemişse) yeni run'a yeniden verilir.
/// </summary>
public sealed partial class WorkflowServiceEndpoint
{
    /// <summary>Temporal: history.longPollExpirationInterval.</summary>
    private static readonly TimeSpan UpdateSoftTimeout = TimeSpan.FromSeconds(20);

    public override Task<UpdateWorkflowExecutionResponse> UpdateWorkflowExecution(UpdateWorkflowExecutionRequest request, ServerCallContext context) =>
        RoutedAsync(context, () => UpdateWorkflowExecutionLocalAsync(request, context), (client, options) => client.UpdateWorkflowExecutionAsync(request, options));

    private async Task<UpdateWorkflowExecutionResponse> UpdateWorkflowExecutionLocalAsync(UpdateWorkflowExecutionRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        var stage = ValidateUpdate(request);
        var meta = request.Request!.Meta!;

        string ns = NamespaceOf(request.Namespace);
        var realm = await RealmAsync(ns, context);
        var engine = await EngineAsync(realm, request.WorkflowExecution!.WorkflowId, context);
        if (meta.UpdateId.Length == 0)
        {
            meta.UpdateId = Guid.CreateVersion7().ToString(); // yönlendirmeden sonra: aynı istek tek kimlik taşır
        }
        try
        {
            for (int attempt = 0; attempt < 3; attempt++)
            {
                var flow = await ResolveRunAsync(engine, realm, request.WorkflowExecution, context);
                var admission = await engine.AdmitUpdateAsync(flow, request.Request, request.FirstExecutionRunId, context.CancellationToken);
                try
                {
                    return await UpdateFromAdmissionAsync(engine, flow, meta.UpdateId, admission, stage, context);
                }
                catch (FlowUpdateAbortedException ex) when (ex.Reason == FlowUpdateAbort.Continuing && string.IsNullOrEmpty(request.WorkflowExecution.RunId))
                {
                    // Run continue-as-new ile kapandı, update henüz görülmemişti: yeni run'a ver (Temporal: iç yeniden deneme).
                }
                catch (FlowUpdateAbortedException ex)
                {
                    throw UpdateAborted(ex.Reason);
                }
            }
            throw new RpcException(new Status(StatusCode.Unavailable, "workflow update was aborted"));
        }
        catch (OperationCanceledException) when (context.CancellationToken.IsCancellationRequested)
        {
            throw new RpcException(new Status(StatusCode.DeadlineExceeded, "Update did not reach the requested stage in time."));
        }
    }

    /// <summary>Update isteğinin doğrulaması; beklenecek aşamayı (varsayılan Completed) döner.</summary>
    private UpdateWorkflowExecutionLifecycleStage ValidateUpdate(UpdateWorkflowExecutionRequest request)
    {
        Require(!string.IsNullOrEmpty(request.WorkflowExecution?.WorkflowId), "WorkflowExecution.WorkflowId is required.");
        Require(request.Request?.Meta is not null, "Update meta is not set on request.");
        var limits = node.Options.Engine.MachineLimits;
        var meta = request.Request!.Meta!;
        Require(System.Text.Encoding.UTF8.GetByteCount(meta.UpdateId) <= limits.MaxIdBytes, "UpdateId length exceeds limit.");
        if (request.Request.CompletionCallbacks.Count > 0)
        {
            // Sessizce atılsaydı işlemi bekleyen Nexus çağıranı sonucu hiç alamazdı.
            throw new RpcException(new Status(StatusCode.Unimplemented, "CompletionCallbacks of an update are not supported by this Seyir server yet."));
        }
        Require(request.Request.Input is not null, "Update input is not set on request.");
        Require(!string.IsNullOrEmpty(request.Request.Input!.Name), "Update name is not set on request.");
        Require(request.Request.CalculateSize() <= limits.MaxPayloadBytes, "Update request exceeds size limit.");
        var stage = request.WaitPolicy?.LifecycleStage ?? UpdateWorkflowExecutionLifecycleStage.Unspecified;
        if (stage == UpdateWorkflowExecutionLifecycleStage.Unspecified)
        {
            stage = UpdateWorkflowExecutionLifecycleStage.Completed; // Temporal varsayılanı
        }
        if (stage == UpdateWorkflowExecutionLifecycleStage.Admitted)
        {
            throw new RpcException(new Status(StatusCode.PermissionDenied,
                "UpdateWorkflowExecution issued asynchronously and waiting on update admitted is not supported."));
        }
        return stage;
    }

    /// <summary>
    /// Kabul sonucunu yanıta çevirir: reddedilen kabuller Temporal'ın hatalarıyla, kayıtlı update sonucuyla, bekleyen update
    /// istenen aşamaya kadar beklenerek. Bekleyen update iptal edilirse <see cref="FlowUpdateAbortedException"/> çağırana gider.
    /// </summary>
    private async Task<UpdateWorkflowExecutionResponse> UpdateFromAdmissionAsync(FlowEngine engine, FlowRef flow, string updateId,
        UpdateAdmission admission, UpdateWorkflowExecutionLifecycleStage stage, ServerCallContext context)
    {
        var limits = node.Options.Engine.MachineLimits;
        switch (admission.Kind)
        {
            case UpdateAdmissionKind.NotFound:
                throw new RpcException(new Status(StatusCode.NotFound, "workflow execution not found"));
            case UpdateAdmissionKind.Closed:
                throw new RpcException(new Status(StatusCode.NotFound, "workflow execution already completed"));
            case UpdateAdmissionKind.Paused:
                throw new RpcException(new Status(StatusCode.FailedPrecondition, "Workflow is paused. Cannot update the workflow."));
            case UpdateAdmissionKind.Held:
                throw Detailed(StatusCode.FailedPrecondition,
                    $"Workflow is held by workflow rule '{admission.HeldBy}'; updates are rejected until the rule is removed.", new WorkflowNotReadyFailure());
            case UpdateAdmissionKind.NotReady:
                throw Detailed(StatusCode.FailedPrecondition,
                    "Unable to perform workflow execution update due to Workflow Task in failed state.", new WorkflowNotReadyFailure());
            case UpdateAdmissionKind.InFlightLimit:
                throw Detailed(StatusCode.ResourceExhausted,
                    $"limit on number of concurrent in-flight updates has been reached ({limits.MaxInFlightUpdates})",
                    new ResourceExhaustedFailure { Cause = ResourceExhaustedCause.ConcurrentLimit, Scope = ResourceExhaustedScope.Namespace });
            case UpdateAdmissionKind.InFlightSizeLimit:
                throw Detailed(StatusCode.ResourceExhausted,
                    $"limit on total payload size of in-flight updates has been reached ({limits.MaxInFlightUpdateBytes} bytes)",
                    new ResourceExhaustedFailure { Cause = ResourceExhaustedCause.ConcurrentLimit, Scope = ResourceExhaustedScope.Namespace });
            case UpdateAdmissionKind.TotalLimit:
                throw new RpcException(new Status(StatusCode.FailedPrecondition,
                    $"The limit on the total number of distinct updates in this workflow has been reached ({limits.MaxUpdatesPerRun}). "
                    + "Make sure any duplicate updates share an Update ID so the server can deduplicate them, and consider rejecting updates that you aren't going to process. "
                    + "You can also Continue-as-New to avoid this; we recommend you check Continue-as-New Suggested in your Workflow."));
            case UpdateAdmissionKind.Recorded:
                return UpdateResponse(flow, updateId, UpdateWorkflowExecutionLifecycleStage.Completed,
                    await RecordedOutcomeAsync(engine, flow, admission, context));
        }
        var (reached, outcome) = await WaitUpdateAsync(admission.Update!, stage, context.CancellationToken);
        return UpdateResponse(flow, updateId, reached, outcome);
    }

    public override Task<PollWorkflowExecutionUpdateResponse> PollWorkflowExecutionUpdate(PollWorkflowExecutionUpdateRequest request, ServerCallContext context) =>
        RoutedAsync(context, () => PollWorkflowExecutionUpdateLocalAsync(request, context), (client, options) => client.PollWorkflowExecutionUpdateAsync(request, options));

    private async Task<PollWorkflowExecutionUpdateResponse> PollWorkflowExecutionUpdateLocalAsync(PollWorkflowExecutionUpdateRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        Require(request.UpdateRef is not null, "UpdateRef is not set on request.");
        var reference = request.UpdateRef!;
        Require(!string.IsNullOrEmpty(reference.WorkflowExecution?.WorkflowId), "UpdateRef.WorkflowExecution.WorkflowId is required.");
        Require(!string.IsNullOrEmpty(reference.UpdateId), "UpdateRef.UpdateId is required.");
        var realm = await RealmAsync(request.Namespace, context);
        var engine = await EngineAsync(realm, reference.WorkflowExecution!.WorkflowId, context);
        var flow = await ResolveRunAsync(engine, realm, reference.WorkflowExecution, context);
        try
        {
            var found = await engine.FindUpdateAsync(flow, reference.UpdateId, context.CancellationToken);
            switch (found.Kind)
            {
                case UpdateAdmissionKind.Recorded:
                    return PollResponse(flow, reference.UpdateId, UpdateWorkflowExecutionLifecycleStage.Completed,
                        await RecordedOutcomeAsync(engine, flow, found, context));
                case UpdateAdmissionKind.Pending:
                    break;
                default:
                    throw new RpcException(new Status(StatusCode.NotFound, $"update \"{reference.UpdateId}\" not found"));
            }
            var stage = request.WaitPolicy?.LifecycleStage ?? UpdateWorkflowExecutionLifecycleStage.Unspecified;
            try
            {
                var (reached, outcome) = await WaitUpdateAsync(found.Update!, stage, context.CancellationToken);
                return PollResponse(flow, reference.UpdateId, reached, outcome);
            }
            catch (FlowUpdateAbortedException ex)
            {
                throw UpdateAborted(ex.Reason == FlowUpdateAbort.Continuing ? FlowUpdateAbort.Closed : ex.Reason);
            }
        }
        catch (OperationCanceledException) when (context.CancellationToken.IsCancellationRequested)
        {
            throw new RpcException(new Status(StatusCode.DeadlineExceeded, "Update did not reach the requested stage in time."));
        }
    }

    /// <summary>
    /// İstenen aşamayı en fazla <see cref="UpdateSoftTimeout"/> bekler (Temporal: WaitLifecycleStage). Süre dolunca
    /// ulaşılan aşama döner (sonuçsuz). Kabul ya da ADMITTED/boş istekte beklenmez, şu anki aşama döner. Kabul edilmiş
    /// update'in kaydı silinirse (cell gitti) sonuç yerine ACCEPTED döner: istemci sonucu yeniden sorar.
    /// </summary>
    private static async ValueTask<(UpdateWorkflowExecutionLifecycleStage Stage, Outcome? Outcome)> WaitUpdateAsync(FlowUpdate update,
        UpdateWorkflowExecutionLifecycleStage stage, CancellationToken ct)
    {
        bool waits = stage is UpdateWorkflowExecutionLifecycleStage.Accepted or UpdateWorkflowExecutionLifecycleStage.Completed;
        using var soft = CancellationTokenSource.CreateLinkedTokenSource(ct);
        soft.CancelAfter(waits ? UpdateSoftTimeout : TimeSpan.Zero);
        try
        {
            if (update.Outcome.IsCompleted || stage == UpdateWorkflowExecutionLifecycleStage.Completed)
            {
                return (UpdateWorkflowExecutionLifecycleStage.Completed, await update.Outcome.WaitAsync(soft.Token));
            }
            if (update.Accepted.IsCompleted || stage == UpdateWorkflowExecutionLifecycleStage.Accepted)
            {
                var rejection = await update.Accepted.WaitAsync(soft.Token);
                if (rejection is not null)
                {
                    return (UpdateWorkflowExecutionLifecycleStage.Completed, new Outcome { Failure = rejection });
                }
                return update.Outcome.IsCompletedSuccessfully
                    ? (UpdateWorkflowExecutionLifecycleStage.Completed, update.Outcome.Result)
                    : (UpdateWorkflowExecutionLifecycleStage.Accepted, null);
            }
            return (UpdateWorkflowExecutionLifecycleStage.Admitted, null);
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            return (IsAccepted(update) ? UpdateWorkflowExecutionLifecycleStage.Accepted : UpdateWorkflowExecutionLifecycleStage.Admitted, null);
        }
        catch (FlowUpdateAbortedException ex) when (ex.Reason == FlowUpdateAbort.Cleared && IsAccepted(update))
        {
            return (UpdateWorkflowExecutionLifecycleStage.Accepted, null);
        }
    }

    private static bool IsAccepted(FlowUpdate update) => update.Accepted.IsCompletedSuccessfully && update.Accepted.Result is null;

    private static async ValueTask<Outcome> RecordedOutcomeAsync(FlowEngine engine, FlowRef flow, UpdateAdmission recorded, ServerCallContext context) =>
        await engine.ReadUpdateOutcomeAsync(flow, recorded.Record!, context.CancellationToken)
            ?? throw new RpcException(new Status(StatusCode.Unavailable, "Update outcome could not be read; retry."));

    /// <summary>Temporal'ın update iptal hataları.</summary>
    private static RpcException UpdateAborted(FlowUpdateAbort reason) => reason switch
    {
        FlowUpdateAbort.Closed => new RpcException(new Status(StatusCode.NotFound, "workflow update was aborted by closing workflow")),
        FlowUpdateAbort.Continuing => new RpcException(new Status(StatusCode.NotFound, "workflow execution already completed")),
        FlowUpdateAbort.TurnFailed => Detailed(StatusCode.FailedPrecondition,
            "Unable to perform workflow execution update due to unexpected workflow task failure.", new WorkflowNotReadyFailure()),
        _ => new RpcException(new Status(StatusCode.Unavailable, "workflow update was aborted")),
    };

    private static UpdateRef UpdateRefOf(FlowRef flow, string updateId) => new() { WorkflowExecution = Execution(flow), UpdateId = updateId };

    private static UpdateWorkflowExecutionResponse UpdateResponse(FlowRef flow, string updateId, UpdateWorkflowExecutionLifecycleStage stage, Outcome? outcome) =>
        new() { UpdateRef = UpdateRefOf(flow, updateId), Stage = stage, Outcome = outcome };

    private static PollWorkflowExecutionUpdateResponse PollResponse(FlowRef flow, string updateId, UpdateWorkflowExecutionLifecycleStage stage, Outcome? outcome) =>
        new() { UpdateRef = UpdateRefOf(flow, updateId), Stage = stage, Outcome = outcome };
}
