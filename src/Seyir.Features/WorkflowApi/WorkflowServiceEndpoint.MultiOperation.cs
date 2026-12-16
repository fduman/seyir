using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
using Grpc.Core;
using Seyir.Core;
using Seyir.Core.Flows;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.ErrorDetails.V1;
using Temporalio.Api.Failure.V1;
using Temporalio.Api.WorkflowService.V1;

namespace Seyir.Features.WorkflowApi;

/// <summary>
/// Update-with-start (Temporal: ExecuteMultiOperation; şimdilik tek geçerli birleşim [StartWorkflow, UpdateWorkflow]).
/// Run yoksa ya da kapanmışsa (ID yeniden kullanım politikası izin veriyorsa) yeni run doğar ve update onun ilk turn'üyle
/// runner'a gider; run çalışıyorsa update ona verilir (aynı başlatma isteği, aynı update ya da çakışma politikası
/// UseExisting). Hatalar Temporal gibi MultiOperationExecutionFailure ile işlem başına durum taşır: başarısız işlem kendi
/// hatasını, diğeri Aborted'ı.
/// </summary>
public sealed partial class WorkflowServiceEndpoint
{
    private const string MultiOperationFailedMessage = "Update-with-Start could not be executed.";

    public override Task<ExecuteMultiOperationResponse> ExecuteMultiOperation(ExecuteMultiOperationRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        if (request.Operations.Count != 2
            || request.Operations[0].OperationCase != ExecuteMultiOperationRequest.Types.Operation.OperationOneofCase.StartWorkflow
            || request.Operations[1].OperationCase != ExecuteMultiOperationRequest.Types.Operation.OperationOneofCase.UpdateWorkflow)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "Operations have to be exactly [Start, Update]."));
        }
        var start = request.Operations[0].StartWorkflow;
        var update = request.Operations[1].UpdateWorkflow;
        // İletimden önce: belirsiz bir iletimden sonra istemcinin yeniden denemesi aynı başlatma ve aynı update olsun.
        if (string.IsNullOrEmpty(start.RequestId))
        {
            start.RequestId = Guid.CreateVersion7().ToString();
        }
        if (update.Request?.Meta is { UpdateId.Length: 0 } meta)
        {
            meta.UpdateId = Guid.CreateVersion7().ToString();
        }
        return RoutedAsync(context, () => ExecuteMultiOperationLocalAsync(request, start, update, context),
            (client, options) => client.ExecuteMultiOperationAsync(request, options));
    }

    private async Task<ExecuteMultiOperationResponse> ExecuteMultiOperationLocalAsync(ExecuteMultiOperationRequest request,
        StartWorkflowExecutionRequest start, UpdateWorkflowExecutionRequest update, ServerCallContext context)
    {
        // İşlem başına kurallar (Temporal: convertToHistoryMultiOperationItem); hata o işlemin durumu olur.
        var startError = StartOperationError(request.Namespace, start);
        RpcException? updateError;
        UpdateWorkflowExecutionLifecycleStage stage = UpdateWorkflowExecutionLifecycleStage.Completed;
        try
        {
            updateError = UpdateOperationError(request.Namespace, start.WorkflowId, update);
            if (updateError is null)
            {
                stage = ValidateUpdate(update);
            }
        }
        catch (RpcException ex)
        {
            updateError = ex;
        }
        if (startError is not null || updateError is not null)
        {
            throw MultiOperationFailed(startError, updateError);
        }

        FlowEngine engine;
        FlowStartRequest startRequest;
        try
        {
            var fields = new StartFields(start.Namespace is { Length: > 0 } ns ? ns : request.Namespace, start.WorkflowId, start.WorkflowType,
                start.TaskQueue, start.Input, start.WorkflowExecutionTimeout, start.WorkflowRunTimeout, start.WorkflowTaskTimeout, start.Identity,
                start.RequestId, start.WorkflowIdReusePolicy, start.WorkflowIdConflictPolicy, start.RetryPolicy, start.CronSchedule, start.Memo,
                start.SearchAttributes, start.Header, start.WorkflowStartDelay)
            {
                UserMetadata = start.UserMetadata, Priority = start.Priority, Links = start.Links, OnConflict = start.OnConflictOptions,
                Callbacks = start.CompletionCallbacks, NexusContext = start.PropagatedNexusSerializationContext,
            };
            (engine, startRequest) = await PrepareStartAsync(fields, signal: null, context);
        }
        catch (RpcException ex)
        {
            throw MultiOperationFailed(ex, null);
        }

        string updateId = update.Request!.Meta!.UpdateId;
        for (int attempt = 0; ; attempt++)
        {
            var (started, admission) = await engine.StartWithUpdateAsync(startRequest, update.Request, context.CancellationToken);
            if (started.Status != FlowCallStatus.Ok || admission is null)
            {
                throw MultiOperationFailed(started.Status switch
                {
                    FlowCallStatus.AlreadyRunning => AlreadyStarted(start.WorkflowId, started),
                    FlowCallStatus.ReuseRejected => AlreadyStarted(start.WorkflowId, started, reuse: true),
                    FlowCallStatus.Blocked => Blocked(started),
                    FlowCallStatus.Ok => new RpcException(new Status(StatusCode.Internal, "Update was not attempted.")),
                    _ => Failure(started.Status),
                }, null);
            }

            var flow = new FlowRef(startRequest.Realm, start.WorkflowId, started.RunId);
            var startResponse = new StartWorkflowExecutionResponse
            {
                RunId = started.RunId.ToString(),
                Started = started.Started,
                FirstExecutionRunId = started.FirstRunId ?? "",
                Status = started.RunStatus == WorkflowExecutionStatus.Unspecified ? WorkflowExecutionStatus.Running : started.RunStatus,
                Link = StartLink(start.Namespace is { Length: > 0 } startNs ? startNs : request.Namespace, startRequest, started),
            };
            UpdateWorkflowExecutionResponse updateResponse;
            try
            {
                try
                {
                    updateResponse = await UpdateFromAdmissionAsync(engine, flow, updateId, admission, stage, context);
                }
                catch (FlowUpdateAbortedException ex) when (!started.Started && ex.Reason is FlowUpdateAbort.Closed or FlowUpdateAbort.Continuing)
                {
                    // Var olan run update'i görmeden kapandı: bir kez daha (yeni run doğabilir; Temporal: Invoke'un tekrarı).
                    if (attempt == 0)
                    {
                        continue;
                    }
                    throw new RpcException(new Status(StatusCode.Aborted, "Workflow update was aborted by closing workflow; retry."));
                }
                catch (FlowUpdateAbortedException ex)
                {
                    throw UpdateAborted(ex.Reason);
                }
                catch (OperationCanceledException) when (context.CancellationToken.IsCancellationRequested)
                {
                    throw new RpcException(new Status(StatusCode.DeadlineExceeded, "Update did not reach the requested stage in time."));
                }
            }
            catch (RpcException ex)
            {
                // Yeni run doğduysa başlatma başarılıdır (Temporal: başlatmanın durumu OK); yoksa başlatma da yarıda kaldı.
                throw started.Started ? MultiOperationFailed(null, ex, startSucceeded: true) : MultiOperationFailed(null, ex);
            }

            return new ExecuteMultiOperationResponse
            {
                Responses =
                {
                    new ExecuteMultiOperationResponse.Types.Response { StartWorkflow = startResponse },
                    new ExecuteMultiOperationResponse.Types.Response { UpdateWorkflow = updateResponse },
                },
            };
        }
    }

    /// <summary>Update-with-start'ta başlatmanın ek kuralları (Temporal: errMultiOp*).</summary>
    private static RpcException? StartOperationError(string ns, StartWorkflowExecutionRequest start)
    {
        if (!string.IsNullOrEmpty(start.Namespace) && start.Namespace != ns)
        {
            return InvalidArgument("Operation namespace did not match request's namespace.");
        }
        if (start.ContinuedFailure is not null || start.LastCompletionResult is not null)
        {
            return new RpcException(new Status(StatusCode.Unimplemented, "ContinuedFailure/LastCompletionResult are not supported by this Seyir server yet."));
        }
        if (!string.IsNullOrEmpty(start.CronSchedule))
        {
            return InvalidArgument("CronSchedule is not allowed.");
        }
        if (start.RequestEagerExecution)
        {
            return InvalidArgument("RequestEagerExecution is not supported."); // Temporal da update-with-start'ta reddeder
        }
        if (start.WorkflowStartDelay is { } delay && delay.ToTimeSpan() > TimeSpan.Zero)
        {
            return InvalidArgument("WorkflowStartDelay is not supported.");
        }
        return null;
    }

    /// <summary>Update-with-start'ta update'in ek kuralları (Temporal: errMultiOp*).</summary>
    private static RpcException? UpdateOperationError(string ns, string workflowId, UpdateWorkflowExecutionRequest update)
    {
        if (!string.IsNullOrEmpty(update.Namespace) && update.Namespace != ns)
        {
            return InvalidArgument("Operation namespace did not match request's namespace.");
        }
        if (!string.IsNullOrEmpty(update.FirstExecutionRunId))
        {
            return InvalidArgument("FirstExecutionRunId is not allowed.");
        }
        if (!string.IsNullOrEmpty(update.WorkflowExecution?.RunId))
        {
            return InvalidArgument("RunId is not allowed.");
        }
        if (update.WorkflowExecution?.WorkflowId != workflowId)
        {
            return InvalidArgument("WorkflowId is not consistent with previous operation(s).");
        }
        return null;
    }

    private static RpcException InvalidArgument(string message) => new(new Status(StatusCode.InvalidArgument, message));

    /// <summary>
    /// Temporal'ın MultiOperationExecution hatası: işlem başına durum (başarısız olan kendi kodu, mesajı ve ayrıntılarıyla;
    /// verilmeyen işlem Aborted + MultiOperationExecutionAborted ya da <paramref name="startSucceeded"/> ise OK). Üst
    /// düzey kod, Aborted olmayan ilk başarısız işlemin kodudur.
    /// </summary>
    private static RpcException MultiOperationFailed(RpcException? start, RpcException? update, bool startSucceeded = false)
    {
        var failure = new MultiOperationExecutionFailure();
        failure.Statuses.Add(start is not null ? OperationStatusOf(start) : startSucceeded ? new MultiOperationExecutionFailure.Types.OperationStatus() : Aborted());
        failure.Statuses.Add(update is not null ? OperationStatusOf(update) : Aborted());
        var code = (start ?? update)?.StatusCode ?? StatusCode.Aborted;
        var details = new Seyir.Protocol.Rpc.Status { Code = (int)code, Message = MultiOperationFailedMessage };
        details.Details.Add(Any.Pack(failure));
        var trailers = new Metadata { { "grpc-status-details-bin", details.ToByteArray() } };
        return new RpcException(new Status(code, MultiOperationFailedMessage), trailers);

        static MultiOperationExecutionFailure.Types.OperationStatus Aborted()
        {
            var aborted = new MultiOperationExecutionFailure.Types.OperationStatus { Code = (int)StatusCode.Aborted, Message = "Operation was aborted." };
            aborted.Details.Add(Any.Pack(new MultiOperationExecutionAborted()));
            return aborted;
        }
    }

    /// <summary>Bir hatanın kodu, mesajı ve (varsa grpc-status-details-bin'deki) ayrıntıları.</summary>
    private static MultiOperationExecutionFailure.Types.OperationStatus OperationStatusOf(RpcException error)
    {
        var status = new MultiOperationExecutionFailure.Types.OperationStatus { Code = (int)error.StatusCode, Message = error.Status.Detail };
        if (error.Trailers.GetValueBytes("grpc-status-details-bin") is { } bytes)
        {
            status.Details.AddRange(Protocol.Rpc.Status.Parser.ParseFrom(bytes).Details);
        }
        return status;
    }
}
