using Grpc.Core;
using Seyir.Core;
using Seyir.Core.Flows;
using Seyir.Core.Ports;
using Seyir.Core.Queues;
using Seyir.Core.Visibility;
using Temporalio.Api.Batch.V1;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.ErrorDetails.V1;
using Temporalio.Api.Workflow.V1;
using Temporalio.Api.WorkflowService.V1;

namespace Seyir.Features.WorkflowApi;

/// <summary>
/// Batch işleri (Temporal: Start/Stop/Describe/ListBatchOperations). İş turn'süz bir flow'dur
/// (<see cref="FlowMachine.BatchFlowId"/> alanında, görünürlükte TemporalBatcher bölümünde); hedeflere işlemi düğümdeki
/// yürütücü uygular.
/// </summary>
public sealed partial class WorkflowServiceEndpoint
{
    /// <summary>Batch flow'unun kayıttaki tipi ve kuyruğu (Temporal: batcher workflow'u; iş dağıtılmaz).</summary>
    public const string BatchWorkflowType = "temporal-sys-batch-workflow";

    private const string BatchTaskQueue = "temporal-sys-batcher";

    public override Task<StartBatchOperationResponse> StartBatchOperation(StartBatchOperationRequest request, ServerCallContext context) =>
        RoutedAsync(context, () => StartBatchOperationLocalAsync(request, context), (client, options) => client.StartBatchOperationAsync(request, options));

    private async Task<StartBatchOperationResponse> StartBatchOperationLocalAsync(StartBatchOperationRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        RequireFormat(RecordFormats.BatchFlow, "Batch operations");
        var options = node.Options.Batch;
        var limits = node.Options.Engine.MachineLimits;
        Require(!string.IsNullOrEmpty(request.JobId), "JobId is not set on request.");
        Require(System.Text.Encoding.UTF8.GetByteCount(request.JobId) <= limits.MaxIdBytes, "JobId exceeds size limit.");
        Require(!string.IsNullOrEmpty(request.Reason), "Reason is not set on request.");
        Require(System.Text.Encoding.UTF8.GetByteCount(request.Reason) <= limits.MaxReasonBytes, "Reason exceeds size limit.");
        Require(request.OperationCase != StartBatchOperationRequest.OperationOneofCase.None, "Batch operation is not set on request.");
        ValidateBatchOperation(request);
        Require(request.MaxOperationsPerSecond >= 0 && float.IsFinite(request.MaxOperationsPerSecond), "MaxOperationsPerSecond must not be negative.");
#pragma warning disable CS0612 // eski executions alanı hâlâ kabul edilir (Temporal gibi)
        bool hasQuery = request.VisibilityQuery.Length > 0;
        bool hasTargets = request.Executions.Count > 0 || request.TargetExecutions.Count > 0;
        Require(hasQuery != hasTargets, hasQuery
            ? "VisibilityQuery and Executions are mutually exclusive."
            : "Must provide either VisibilityQuery or Executions.");
        Require(request.Executions.Count == 0 || request.TargetExecutions.Count == 0, "Executions and TargetExecutions are mutually exclusive.");
        bool activities = BatchOperationKinds.TargetsStandaloneActivities(request);
        var stored = request.Clone();
        if (stored.Executions.Count > 0)
        {
            // Eski alan: hedefler target_executions'ta saklanır (yürütücü tek alanı okur).
            stored.TargetExecutions.Add(stored.Executions.Select(e => new Execution
            {
                Type = ExecutionType.Workflow, BusinessId = e.WorkflowId, RunId = e.RunId,
            }));
            stored.Executions.Clear();
        }
#pragma warning restore CS0612
        Require(stored.TargetExecutions.Count <= options.MaxTargets, $"Executions exceeds the limit of {options.MaxTargets}.");
        foreach (var target in stored.TargetExecutions)
        {
            Require(!string.IsNullOrEmpty(target.BusinessId), "Execution id is required.");
            var expected = activities ? ExecutionType.Activity : ExecutionType.Workflow;
            Require(target.Type == expected || target.Type == ExecutionType.Unspecified,
                $"Execution type {target.Type} does not match batch operation {request.OperationCase}.");
            target.Type = expected;
        }

        var realm = await RealmAsync(request.Namespace, context, startsWork: true);
        string flowId = FlowMachine.BatchFlowId(request.JobId);
        var engine = await EngineAsync(realm, flowId, context);

        long total = stored.TargetExecutions.Count;
        if (hasQuery)
        {
            var query = activities
                ? await ParseActivityQueryAsync(request.VisibilityQuery, realm, context.CancellationToken)
                : await ParseQueryAsync(request.VisibilityQuery, realm, context.CancellationToken);
            string narrowed = Batch.BatchRunner.QueryOf(request);
            if (!activities && narrowed != request.VisibilityQuery)
            {
                // Kullanıcı sorgusu önce kendi başına doğrulandı (parantezi kapatıp daraltmayı delemesin, GROUP BY reddedilsin).
                Require(query.GroupBy is null, "invalid query: 'GROUP BY' clause is not supported by batch operations");
                query = await ParseQueryAsync(narrowed, realm, context.CancellationToken);
            }
            Require(query.GroupBy is null, "invalid query: 'GROUP BY' clause is not supported by batch operations");
            total = (await catalog.CountAsync(new CatalogCountRequest(realm, query.Filter, null), context.CancellationToken)).Count;
        }
        // Aynı iş kimliği önce: yeniden deneme (yanıtı kaybolmuş başlatma) eşzamanlılık sınırına değil AlreadyExists'e takılsın.
        if (await engine.GetCurrentAsync(realm, flowId, context.CancellationToken) is { } existing)
        {
            throw Detailed(StatusCode.AlreadyExists, $"batch operation \"{request.JobId}\" already exists",
                new WorkflowExecutionAlreadyStartedFailure { RunId = existing.RunId.ToString() });
        }
        // Temporal: frontend.MaxConcurrentBatchOperationPerNamespace (görünürlükten sayılır; kısa gecikmeyle).
        long running = (await catalog.CountAsync(new CatalogCountRequest(realm, VisibilityQueries.BatchFilter(runningOnly: true), null),
            context.CancellationToken)).Count;
        if (running >= options.MaxConcurrentPerNamespace)
        {
            throw new RpcException(new Status(StatusCode.ResourceExhausted, "Max concurrent batch operations is reached"));
        }

        var start = new FlowStartRequest(realm, flowId, Guid.CreateVersion7().ToString(), BatchWorkflowType, BatchTaskQueue,
            Input: null, RunTimeout: null, TurnTimeout: TimeSpan.Zero, BatchIdentity(request))
        {
            // İş kimliği saklama süresi boyunca tektir: Describe hep aynı işi gösterir.
            ReusePolicy = WorkflowIdReusePolicy.RejectDuplicate,
            ConflictPolicy = WorkflowIdConflictPolicy.Fail,
            RealmName = NamespaceOf(request.Namespace),
            Batch = new BatchStart(stored, total),
        };
        var result = await engine.StartAsync(start, context.CancellationToken);
        return result.Status switch
        {
            FlowCallStatus.Ok => new StartBatchOperationResponse(),
            FlowCallStatus.AlreadyRunning or FlowCallStatus.ReuseRejected => throw Detailed(StatusCode.AlreadyExists,
                $"batch operation \"{request.JobId}\" already exists",
                new WorkflowExecutionAlreadyStartedFailure { RunId = result.RunId.ToString(), StartRequestId = result.StartRequestId ?? "" }),
            _ => throw Failure(result.Status),
        };
    }

    /// <summary>İşleme özgü doğrulama; Seyir'de olmayan seçenekler <c>Unimplemented</c>.</summary>
    private static void ValidateBatchOperation(StartBatchOperationRequest request)
    {
        static RpcException Unsupported(string what) => new(new Status(StatusCode.Unimplemented, $"{what} is not supported by this Seyir server."));
        switch (request.OperationCase)
        {
            case StartBatchOperationRequest.OperationOneofCase.UpdateWorkflowOptionsOperation:
                throw Unsupported("Batch operation UpdateWorkflowOptions"); // UpdateWorkflowExecutionOptions yok
            case StartBatchOperationRequest.OperationOneofCase.SignalOperation:
                Require(!string.IsNullOrEmpty(request.SignalOperation.Signal), "SignalName is required.");
                break;
            case StartBatchOperationRequest.OperationOneofCase.ResetOperation:
                var reset = request.ResetOperation;
                if (reset.PostResetOperations.Count > 0)
                {
                    throw Unsupported("PostResetOperations");
                }
                var options = BatchOperationKinds.ResetOptionsOf(reset);
                if (options.TargetCase == ResetOptions.TargetOneofCase.BuildId)
                {
                    throw Unsupported("Reset to a build id"); // worker versioning yok
                }
                Require(options.TargetCase != ResetOptions.TargetOneofCase.None,
                    "Reset target (first workflow task, last workflow task or workflow task id) is required.");
                Require(options.TargetCase != ResetOptions.TargetOneofCase.WorkflowTaskId || options.WorkflowTaskId > 0,
                    "WorkflowTaskId must be positive.");
                break;
            case StartBatchOperationRequest.OperationOneofCase.UnpauseActivitiesOperation:
                Require(request.UnpauseActivitiesOperation.ActivityCase != BatchOperationUnpauseActivities.ActivityOneofCase.None,
                    "Activity type or match_all is required.");
                break;
            case StartBatchOperationRequest.OperationOneofCase.ResetActivitiesOperation:
                Require(request.ResetActivitiesOperation.ActivityCase != BatchOperationResetActivities.ActivityOneofCase.None,
                    "Activity type or match_all is required.");
                break;
            case StartBatchOperationRequest.OperationOneofCase.UpdateActivityOptionsOperation:
                Require(request.UpdateActivityOptionsOperation.ActivityCase != BatchOperationUpdateActivityOptions.ActivityOneofCase.None,
                    "Activity type or match_all is required.");
                break;
        }
    }

    /// <summary>İşlemin kimliği (her işlem mesajında ayrı alan; yoksa boş).</summary>
    private static string BatchIdentity(StartBatchOperationRequest request) => request.OperationCase switch
    {
        StartBatchOperationRequest.OperationOneofCase.TerminationOperation => request.TerminationOperation.Identity,
        StartBatchOperationRequest.OperationOneofCase.CancellationOperation => request.CancellationOperation.Identity,
        StartBatchOperationRequest.OperationOneofCase.SignalOperation => request.SignalOperation.Identity,
        StartBatchOperationRequest.OperationOneofCase.DeletionOperation => request.DeletionOperation.Identity,
        StartBatchOperationRequest.OperationOneofCase.ResetOperation => request.ResetOperation.Identity,
        StartBatchOperationRequest.OperationOneofCase.UnpauseActivitiesOperation => request.UnpauseActivitiesOperation.Identity,
        StartBatchOperationRequest.OperationOneofCase.ResetActivitiesOperation => request.ResetActivitiesOperation.Identity,
        StartBatchOperationRequest.OperationOneofCase.UpdateActivityOptionsOperation => request.UpdateActivityOptionsOperation.Identity,
        StartBatchOperationRequest.OperationOneofCase.CancelActivitiesOperation => request.CancelActivitiesOperation.Identity,
        StartBatchOperationRequest.OperationOneofCase.TerminateActivitiesOperation => request.TerminateActivitiesOperation.Identity,
        _ => "",
    };

    public override Task<DescribeBatchOperationResponse> DescribeBatchOperation(DescribeBatchOperationRequest request, ServerCallContext context) =>
        RoutedAsync(context, () => DescribeBatchOperationLocalAsync(request, context), (client, options) => client.DescribeBatchOperationAsync(request, options));

    private async Task<DescribeBatchOperationResponse> DescribeBatchOperationLocalAsync(DescribeBatchOperationRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        var (engine, flow) = await BatchFlowAsync(request.Namespace, request.JobId, context);
        // Temporal (#12077): yalnızca batch işleri; flow kimliğinin öneki zaten başka türü dışlar, tür de denetlenir.
        return await engine.ReadAsync(flow, m => m.IsBatch ? BatchDescriptionOf(m) : null, context.CancellationToken)
            ?? throw new RpcException(new Status(StatusCode.InvalidArgument, "JobId is not a batch operation."));
    }

    private static DescribeBatchOperationResponse BatchDescriptionOf(FlowMachine m)
    {
        var state = m.Info.Batch;
        var request = state.Request;
        var response = new DescribeBatchOperationResponse
        {
            OperationType = BatchOperationKinds.Of(request).Type,
            JobId = FlowMachine.BatchJobIdOf(m.Info.FlowId),
            State = BatchStateOf((WorkflowExecutionStatus)m.Info.Status),
            StartTime = m.Info.StartTime,
            CloseTime = m.Info.CloseTime,
            TotalOperationCount = state.TotalEstimate,
            CompleteOperationCount = state.SuccessCount,
            FailureOperationCount = state.FailureCount,
            Identity = BatchIdentity(request),
            Reason = request.Reason,
            Query = request.VisibilityQuery,
        };
        response.Executions.Add(request.TargetExecutions);
        return response;
    }

    /// <summary>Temporal: çalışan → Running, tamamlanan → Completed, öbür kapanışlar (sonlandırılan dahil) → Failed.</summary>
    private static BatchOperationState BatchStateOf(WorkflowExecutionStatus status) => status switch
    {
        WorkflowExecutionStatus.Running => BatchOperationState.Running,
        WorkflowExecutionStatus.Completed => BatchOperationState.Completed,
        _ => BatchOperationState.Failed,
    };

    public override Task<StopBatchOperationResponse> StopBatchOperation(StopBatchOperationRequest request, ServerCallContext context) =>
        RoutedAsync(context, () => StopBatchOperationLocalAsync(request, context), (client, options) => client.StopBatchOperationAsync(request, options));

    /// <summary>İşi sonlandırır (Temporal: batcher workflow'unu sonlandırır); yalnızca batch işi, çalışıyorsa.</summary>
    private async Task<StopBatchOperationResponse> StopBatchOperationLocalAsync(StopBatchOperationRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        Require(!string.IsNullOrEmpty(request.Reason), "Reason is not set on request.");
        var (engine, flow) = await BatchFlowAsync(request.Namespace, request.JobId, context);
        var result = await engine.UpdateAsync(flow, (m, now) =>
            !m.IsBatch ? FlowOpResult.Invalid : m.Terminate(request.Reason, null, request.Identity, now), context.CancellationToken);
        return result.Status switch
        {
            FlowCallStatus.Ok => new StopBatchOperationResponse(),
            FlowCallStatus.Closed => throw new RpcException(new Status(StatusCode.NotFound, "batch operation already completed")),
            FlowCallStatus.Invalid => throw new RpcException(new Status(StatusCode.InvalidArgument, "JobId is not a batch operation, or the reason or identity exceeds the size limit.")),
            _ => throw BatchFailure(result.Status),
        };
    }

    public override async Task<ListBatchOperationsResponse> ListBatchOperations(ListBatchOperationsRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        var realm = await RealmAsync(request.Namespace, context);
        int pageSize = request.PageSize <= 0 || request.PageSize > MaxVisibilityPageSize ? MaxVisibilityPageSize : request.PageSize;
        var page = await catalog.ListAsync(new CatalogListRequest(realm, pageSize, ReadPageToken(request.NextPageToken),
            VisibilityQueries.BatchFilter(runningOnly: false)), context.CancellationToken);
        var response = new ListBatchOperationsResponse { NextPageToken = WritePageToken(page.Next) };
        foreach (var blob in page.Executions)
        {
            var e = FlowCodec.Decode(blob, WorkflowExecutionInfo.Parser);
            string? type = e.Memo?.Fields.TryGetValue(BatchOperationKinds.TypeMemoKey, out var payload) == true ? CatalogEntries.JsonStringOf(payload) : null;
            response.OperationInfo.Add(new BatchOperationInfo
            {
                JobId = FlowMachine.BatchJobIdOf(e.Execution.WorkflowId),
                State = BatchStateOf(e.Status),
                StartTime = e.StartTime,
                CloseTime = e.CloseTime,
                OperationType = BatchOperationKinds.FromName(type ?? ""),
            });
        }
        return response;
    }

    /// <summary>İşin motoru ve güncel run'ı.</summary>
    private async ValueTask<(FlowEngine Engine, FlowRef Flow)> BatchFlowAsync(string ns, string jobId, ServerCallContext context)
    {
        Require(!string.IsNullOrEmpty(jobId), "JobId is not set on request.");
        var realm = await RealmAsync(ns, context);
        string flowId = FlowMachine.BatchFlowId(jobId);
        var engine = await EngineAsync(realm, flowId, context);
        var current = await engine.GetCurrentAsync(realm, flowId, context.CancellationToken) ?? throw BatchNotFound();
        return (engine, new FlowRef(realm, flowId, current.RunId));
    }

    private static RpcException BatchNotFound() => new(new Status(StatusCode.NotFound, "batch operation not found"));

    private static RpcException BatchFailure(FlowCallStatus status) => status switch
    {
        FlowCallStatus.NotFound or FlowCallStatus.Stale => BatchNotFound(),
        _ => Failure(status),
    };
}
