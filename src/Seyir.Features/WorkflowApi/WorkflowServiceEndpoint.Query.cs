using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
using Grpc.Core;
using Seyir.Core;
using Seyir.Core.Flows;
using Seyir.Core.Lanes;
using Seyir.Core.Ports;
using Seyir.Protocol.Node;
using Seyir.Protocol.Wire;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.ErrorDetails.V1;
using Temporalio.Api.History.V1;
using Temporalio.Api.Query.V1;
using Temporalio.Api.WorkflowService.V1;

namespace Seyir.Features.WorkflowApi;

/// <summary>
/// Query (Temporal: QueryWorkflow ve RespondQueryTaskCompleted). Karar flow'un sahibinde verilir:
/// - Turn bekliyor ya da çalışıyorsa query bekletilir ve o turn'le (Temporal: tutarlı query) cevaplanır.
/// - Değilse query, flow'un task queue'sunun lane'inde bekleyen bir poller'a kalıcı olmadan verilir; runner history'yi
///   baştan replay edip cevaplar. Cevap görev jetonundaki lane'e yönlendirilir ve orada bekleyen çağrıya verilir.
/// Sticky task queue yok: query her zaman normal task queue'ya gider ve bütün history'yi taşır.
/// </summary>
public sealed partial class WorkflowServiceEndpoint
{
    private const int QueryToken = 3;

    /// <summary>İstemci süre vermediyse query en fazla bu kadar bekler (poller ya da cevap gelmezse).</summary>
    private static readonly TimeSpan MaxQueryWait = TimeSpan.FromMinutes(1);

    private static readonly Dictionary<string, WorkflowQuery> Empty = [];

    public override Task<QueryWorkflowResponse> QueryWorkflow(QueryWorkflowRequest request, ServerCallContext context) =>
        RoutedAsync(context, () => QueryWorkflowLocalAsync(request, context), (client, options) => client.QueryWorkflowAsync(request, options));

    private async Task<QueryWorkflowResponse> QueryWorkflowLocalAsync(QueryWorkflowRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        Require(!string.IsNullOrEmpty(request.Execution?.WorkflowId), "Execution.WorkflowId is required.");
        Require(!string.IsNullOrEmpty(request.Query?.QueryType), "Query.QueryType is required.");
        string ns = NamespaceOf(request.Namespace);
        var realm = RealmNames.IdOf(ns);
        var engine = await EngineAsync(realm, request.Execution!.WorkflowId, context);
        var flow = await ResolveRunAsync(engine, realm, request.Execution, context);

        using var wait = CancellationTokenSource.CreateLinkedTokenSource(context.CancellationToken);
        DateTimeOffset? deadline = null;
        if (context.Deadline == DateTime.MaxValue)
        {
            wait.CancelAfter(MaxQueryWait);
        }
        else
        {
            deadline = new DateTimeOffset(DateTime.SpecifyKind(context.Deadline, DateTimeKind.Utc));
        }

        bool direct = false;
        for (int attempt = 0; attempt < 4; attempt++)
        {
            var plan = await engine.PlanQueryAsync(flow, request.Query!, request.QueryRejectCondition, deadline, direct, wait.Token);
            switch (plan.Kind)
            {
                case QueryPlanKind.Rejected:
                    return new QueryWorkflowResponse { QueryRejected = new QueryRejected { Status = plan.Status } };
                case QueryPlanKind.NotReady:
                    throw Detailed(StatusCode.FailedPrecondition, plan.Message ?? "Workflow is not ready.", new WorkflowNotReadyFailure());
                case QueryPlanKind.BufferFull:
                    throw Detailed(StatusCode.ResourceExhausted,
                        "consistent query buffer is full, this may be caused by too many queries and workflow not able to process query fast enough",
                        new ResourceExhaustedFailure { Cause = ResourceExhaustedCause.BusyWorkflow, Scope = ResourceExhaustedScope.Namespace });
                case QueryPlanKind.Direct:
                    return Answer(await DirectQueryAsync(engine, plan.Target!, request.Query!, ns, context, wait.Token));
                case QueryPlanKind.Buffered:
                    var outcome = await WaitBufferedAsync(engine, plan.Buffered!, wait.Token);
                    switch (outcome.State)
                    {
                        case BufferedQueryState.Answered:
                            return Answer(outcome.Result!);
                        case BufferedQueryState.Failed:
                            throw new RpcException(new Status(StatusCode.InvalidArgument, outcome.Message ?? "Query failed."));
                        case BufferedQueryState.Cleared:
                            throw new RpcException(new Status(StatusCode.Unavailable, "buffered query cleared, please retry"));
                        default:
                            direct = true; // turn cevaplamadan bitti: doğrudan gönder
                            continue;
                    }
                default:
                    throw new RpcException(new Status(StatusCode.NotFound, "Workflow execution not found."));
            }
        }
        throw new RpcException(new Status(StatusCode.Unavailable, "Query could not be dispatched; retry."));
    }

    private static async ValueTask<BufferedQueryOutcome> WaitBufferedAsync(FlowEngine engine, BufferedQuery query, CancellationToken ct)
    {
        try
        {
            return await query.Outcome.WaitAsync(ct);
        }
        finally
        {
            engine.RemoveQuery(query);
        }
    }

    /// <summary>Query'yi flow'un task queue'sunda bekleyen bir poller'a verir ve cevabını bekler.</summary>
    private async ValueTask<WorkflowQueryResult> DirectQueryAsync(FlowEngine engine, QueryTarget target, WorkflowQuery query, string ns,
        ServerCallContext context, CancellationToken ct)
    {
        var history = await engine.ReadHistoryAsync(target.Flow, 1, target.NextEventId, ct)
            ?? throw new RpcException(new Status(StatusCode.NotFound, "Workflow execution not found."));
        var task = new QueryTask
        {
            QueryId = Guid.NewGuid().ToString(),
            RealmName = ns,
            FlowId = target.Flow.FlowId,
            RunId = target.Flow.RunId.ToString(),
            WorkflowType = target.WorkflowType,
            PreviousStartedEventId = target.PreviousStartedEventId,
            Query = query,
        };
        task.History.AddRange(history);

        int partition = LanePartitions.Pick();
        var key = LanePartitions.KeyOf(target.Flow.Realm, target.TaskQueue, LaneKind.Turn, partition);
        var route = await RouteLaneAsync(key, context);
        try
        {
            if (route.IsLocal)
            {
                return await (await LanesAsync(context)).Get(key).QueryAsync(target.Flow, task, ct);
            }
            if (route.OwnerAddress is { } owner)
            {
                var deadline = context.Deadline == DateTime.MaxValue ? DateTime.UtcNow + MaxQueryWait : context.Deadline;
                var offer = new OfferQueryRequest { RealmId = target.Flow.Realm.ToString(), TaskQueue = target.TaskQueue, Partition = partition, Task = task };
                return await peers.QueryAsync(owner, offer, deadline, ct);
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw new RpcException(new Status(StatusCode.DeadlineExceeded, "No worker answered the query in time."));
        }
        catch (Exception ex) when (ex is LaneUnavailableException or LaneLostException)
        {
            throw new RpcException(new Status(StatusCode.Unavailable, "Task queue moved to another node; retry."));
        }
        throw new RpcException(new Status(StatusCode.Unavailable, "Task queue owner is not known yet; retry."));
    }

    /// <summary>Runner'ın cevabı (Temporal: matching'in QueryWorkflow yanıtı ya da QueryFailed hatası).</summary>
    private static QueryWorkflowResponse Answer(WorkflowQueryResult result) => result.ResultType switch
    {
        QueryResultType.Answered => new QueryWorkflowResponse { QueryResult = result.Answer },
        QueryResultType.Failed => throw Detailed(StatusCode.InvalidArgument, result.ErrorMessage, new QueryFailedFailure { Failure = result.Failure }),
        _ => throw new RpcException(new Status(StatusCode.Internal, "unknown query completed type")),
    };

    public override async Task<RespondQueryTaskCompletedResponse> RespondQueryTaskCompleted(RespondQueryTaskCompletedRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        var token = ReadToken(request.TaskToken, QueryToken);
        Require(!string.IsNullOrEmpty(token.QueryId) && !string.IsNullOrEmpty(token.LaneName), "Invalid task token.");
        Require(request.CompletedType is QueryResultType.Answered or QueryResultType.Failed, "Invalid CompletedType.");
        var key = new LaneKey(new RealmId(Guid.ParseExact(token.RealmId, "N")), token.LaneName, LaneKind.Turn);
        var route = await RouteLaneAsync(key, context);
        if (route.IsLocal)
        {
            var result = new WorkflowQueryResult
            {
                ResultType = request.CompletedType,
                Answer = request.QueryResult,
                ErrorMessage = request.ErrorMessage,
                Failure = request.Failure,
            };
            if (result.ResultType == QueryResultType.Answered && result.Answer is { } answer
                && answer.CalculateSize() > node.Options.Engine.MachineLimits.MaxPayloadBytes)
            {
                // Temporal: sınırı aşan cevap query'yi başarısız kılar.
                result = new WorkflowQueryResult { ResultType = QueryResultType.Failed, ErrorMessage = "Query result size exceeds the limit." };
            }
            return (await LanesAsync(context)).TryGet(key)?.AnswerQuery(token.QueryId, result) == true
                ? new RespondQueryTaskCompletedResponse()
                : throw new RpcException(new Status(StatusCode.NotFound, "query task not found, or already expired"));
        }
        if (route.OwnerAddress is { } owner && !peers.IsForwarded(context))
        {
            return await peers.ForwardAsync(owner, context, (client, options) => client.RespondQueryTaskCompletedAsync(request, options));
        }
        throw new RpcException(new Status(StatusCode.Unavailable, "Task queue owner is not known yet; retry."));
    }

    /// <summary>Query görevi için poll yanıtı: run'ın query anındaki bütün history'si ve query.</summary>
    private static PollWorkflowTaskQueueResponse QueryTaskResponse(string ns, StartedQuery query, string taskQueue)
    {
        var task = query.Task;
        var history = new History();
        history.Events.AddRange(task.History);
        return new PollWorkflowTaskQueueResponse
        {
            TaskToken = new TaskToken
            {
                RealmName = ns,
                RealmId = query.Flow.Realm.ToString(),
                FlowId = query.Flow.FlowId,
                RunId = query.Flow.RunId.ToString(),
                Kind = QueryToken,
                LaneName = query.Lane.Name,
                QueryId = task.QueryId,
            }.ToByteString(),
            WorkflowExecution = Execution(query.Flow),
            WorkflowType = new Temporalio.Api.Common.V1.WorkflowType { Name = task.WorkflowType },
            PreviousStartedEventId = task.PreviousStartedEventId,
            Attempt = 1,
            History = history,
            Query = task.Query,
            WorkflowExecutionTaskQueue = new Temporalio.Api.TaskQueue.V1.TaskQueue { Name = taskQueue, Kind = TaskQueueKind.Normal },
        };
    }

    /// <summary>SDK'ların beklediği zengin hata ayrıntısıyla (grpc-status-details-bin) hata.</summary>
    private static RpcException Detailed(StatusCode code, string message, IMessage detail)
    {
        var details = new Seyir.Protocol.Rpc.Status { Code = (int)code, Message = message };
        details.Details.Add(Any.Pack(detail));
        var trailers = new Metadata { { "grpc-status-details-bin", details.ToByteArray() } };
        return new RpcException(new Status(code, message), trailers);
    }
}
