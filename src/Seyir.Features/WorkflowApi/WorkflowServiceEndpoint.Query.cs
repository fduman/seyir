using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
using Grpc.Core;
using Seyir.Core;
using Seyir.Core.Flows;
using Seyir.Core.Lanes;
using Seyir.Core.Ports;
using Seyir.Features.Node;
using Seyir.Protocol.Node;
using Seyir.Protocol.Wire;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.ErrorDetails.V1;
using Temporalio.Api.History.V1;
using Temporalio.Api.Query.V1;
using Temporalio.Api.WorkflowService.V1;

namespace Seyir.Features.WorkflowApi;

/// <summary>
/// Query (Temporal: QueryWorkflow ve RespondQueryTaskCompleted). Karar flow'un sahibinde verilir:
/// - Turn bekliyor ya da çalışıyorsa query bekletilir ve o turn'le (Temporal: tutarlı query) cevaplanır.
/// - Değilse query, flow'un task queue'sunun lane'inde bekleyen bir poller'a kalıcı olmadan verilir. History görevle
///   taşınmaz: poller'a verilirken flow'un sahibinden okunur (Temporal: matching'in poll anındaki history okuması);
///   runner baştan replay edip cevaplar. Cevap görev jetonundaki lane'e yönlendirilir ve orada bekleyen çağrıya verilir.
/// Run sticky ise query önce worker'ın sticky kuyruğuna history'siz gider (worker run'ı önbelleğinden cevaplar);
/// sticky worker süresinde cevaplamazsa sticky kapanır ve query normal kuyruğa gider (Temporal ile aynı).
/// </summary>
public sealed partial class WorkflowServiceEndpoint
{
    private const int QueryToken = 3;

    /// <summary>İstemci süre vermediyse query en fazla bu kadar bekler (poller ya da cevap gelmezse).</summary>
    private static readonly TimeSpan MaxQueryWait = TimeSpan.FromMinutes(1);

    /// <summary>Query görevinin history'sini okumanın üst sınırı (poller beklerken).</summary>
    private static readonly TimeSpan QueryHistoryLimit = TimeSpan.FromSeconds(30);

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
        var realm = await RealmAsync(ns, context);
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
        // Lane'deki beklemenin sonu: "poller yok" hatası bundan bir saniye önce verilir.
        var laneDeadline = deadline?.UtcDateTime ?? DateTime.UtcNow + MaxQueryWait;
        try
        {
            var response = await QueryLoopAsync(engine, flow, request, deadline, laneDeadline, context, wait.Token);
            // Nexus handler'ı query'yi işlemin parçası olarak yaparsa SDK bu linki çağıranın olayına taşır.
            response.Link = new Link
            {
                Workflow = new Link.Types.Workflow
                {
                    Namespace = ns, WorkflowId = flow.FlowId, RunId = flow.RunId.ToString(),
                    Reason = response.QueryRejected is null ? "Query processed" : "Query rejected",
                },
            };
            return response;
        }
        catch (OperationCanceledException) when (wait.IsCancellationRequested)
        {
            // Temporal: ctx.Err(); istemci yanıtı süre aşımı olarak görür.
            throw new RpcException(new Status(StatusCode.DeadlineExceeded, "Query did not complete in time."));
        }
    }

    private async Task<QueryWorkflowResponse> QueryLoopAsync(FlowEngine engine, FlowRef flow, QueryWorkflowRequest request,
        DateTimeOffset? deadline, DateTime laneDeadline, ServerCallContext context, CancellationToken ct)
    {
        bool direct = false;
        for (int attempt = 0; attempt < 4; attempt++)
        {
            var plan = await engine.PlanQueryAsync(flow, request.Query!, request.QueryRejectCondition, deadline, direct, ct);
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
                    return Answer(await DirectQueryAsync(engine, plan.Target!, request.Query!, laneDeadline, context, ct));
                case QueryPlanKind.Buffered:
                    var outcome = await WaitBufferedAsync(engine, plan.Buffered!, ct);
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
                    throw new RpcException(new Status(StatusCode.NotFound, "workflow execution not found"));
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

    /// <summary>
    /// Query'yi bekleyen bir poller'a verir ve cevabını bekler: run sticky ise önce sticky kuyruğa (süresi sticky
    /// schedule-to-start), olmazsa sticky'yi kapatıp normal kuyruğa (Temporal: queryDirectlyThroughMatching).
    /// </summary>
    private async ValueTask<WorkflowQueryResult> DirectQueryAsync(FlowEngine engine, QueryTarget target, WorkflowQuery query, DateTime deadline,
        ServerCallContext context, CancellationToken ct)
    {
        if (target.StickyQueue is { } sticky)
        {
            var stickyDeadline = DateTime.UtcNow + target.StickyTimeout;
            using var limit = CancellationTokenSource.CreateLinkedTokenSource(ct);
            limit.CancelAfter(target.StickyTimeout);
            try
            {
                var key = new LaneKey(target.Flow.Realm, sticky, LaneKind.StickyTurn);
                // Temporal gibi kendi süresiyle (istemcinin kısa süresi sticky'yi kapatmasın: o durumda ct iptal olur).
                return await OfferQueryAsync(key, 0, target, StickyTask(target, query), stickyDeadline, sticky: true, context, limit.Token);
            }
            catch (Exception ex) when (!ct.IsCancellationRequested && (ex is OperationCanceledException or NoRecentPollerException
                or LaneUnavailableException or LaneLostException or QueryTaskFailedException or StickyUnavailableException
                || ex is RpcException { StatusCode: StatusCode.DeadlineExceeded or StatusCode.Unavailable }))
            {
                // Sticky worker yok ya da süresinde cevaplamadı: sticky kapanır, query normal kuyruğa (en iyi çaba).
                try
                {
                    await engine.UpdateAsync(target.Flow, (m, _) => m.ResetSticky(), ct);
                }
                catch (Exception reset) when (reset is not OperationCanceledException && reset is not OutOfMemoryException)
                {
                    // Sıfırlanamadıysa sonraki turn başka worker'a düşünce sticky yine kapanır.
                }
            }
        }
        int partition = LanePartitions.Pick();
        var normal = LanePartitions.KeyOf(target.Flow.Realm, target.TaskQueue, LaneKind.Turn, partition);
        var task = new QueryTask
        {
            QueryId = Guid.CreateVersion7().ToString(),
            FlowId = target.Flow.FlowId,
            RunId = target.Flow.RunId.ToString(),
            Query = query,
        };
        try
        {
            return await OfferQueryAsync(normal, partition, target, task, deadline, sticky: false, context, ct);
        }
        catch (NoRecentPollerException ex)
        {
            throw new RpcException(new Status(StatusCode.FailedPrecondition, ex.Message));
        }
        catch (QueryLimitExceededException ex)
        {
            throw new RpcException(new Status(StatusCode.ResourceExhausted, ex.Message));
        }
        catch (Exception ex) when (ex is LaneUnavailableException or LaneLostException or QueryTaskFailedException)
        {
            throw new RpcException(new Status(StatusCode.Unavailable, "Query could not be delivered to a worker yet; retry."));
        }
    }

    /// <summary>Sticky query görevi: history taşımaz, poll yanıtının alanları görevin içinde.</summary>
    private static QueryTask StickyTask(QueryTarget target, WorkflowQuery query) => new()
    {
        QueryId = Guid.CreateVersion7().ToString(),
        FlowId = target.Flow.FlowId,
        RunId = target.Flow.RunId.ToString(),
        Query = query,
        Sticky = true,
        WorkflowType = target.WorkflowType,
        PreviousStartedEventId = target.PreviousStartedEventId,
        TaskQueue = target.TaskQueue,
    };

    /// <summary>Query görevini lane'in sahibine (bu düğüm ya da iç RPC) verir ve cevabını bekler.</summary>
    private async ValueTask<WorkflowQueryResult> OfferQueryAsync(LaneKey key, int partition, QueryTarget target, QueryTask task, DateTime deadline,
        bool sticky, ServerCallContext context, CancellationToken ct)
    {
        var route = await RouteLaneAsync(key, context);
        if (route.IsLocal)
        {
            var lanes = await LanesAsync(context);
            var lane = sticky ? lanes.StickyLane(key) ?? throw new StickyUnavailableException("Sticky worker unavailable.") : lanes.Get(key);
            return await lane.QueryAsync(target.Flow, task, deadline, ct);
        }
        if (route.OwnerAddress is { } owner)
        {
            // Düğüm kapanırken uzak bekleme kapanışı tutmasın (yerel beklemeleri lane'lerin kapanması bırakır).
            using var drain = CancellationTokenSource.CreateLinkedTokenSource(ct, node.Draining);
            var offer = new OfferQueryRequest { RealmId = target.Flow.Realm.ToString(), TaskQueue = key.Name, Partition = partition, Task = task };
            try
            {
                return await peers.QueryAsync(owner, offer, deadline, drain.Token);
            }
            catch (OperationCanceledException) when (node.Draining.IsCancellationRequested && !ct.IsCancellationRequested)
            {
                throw new RpcException(new Status(StatusCode.Unavailable, "Node is shutting down; retry."));
            }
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
        var token = await ReadLiveTokenAsync(request.TaskToken, QueryToken, request.Namespace, context);
        Require(!string.IsNullOrEmpty(token.QueryId) && !string.IsNullOrEmpty(token.LaneName), "Invalid task token.");
        Require(request.CompletedType is QueryResultType.Answered or QueryResultType.Failed, "Invalid CompletedType.");
        var key = new LaneKey(new RealmId(Guid.ParseExact(token.RealmId, "N")), token.LaneName, token.Sticky ? LaneKind.StickyTurn : LaneKind.Turn);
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

    /// <summary>
    /// Bir poller'ın aldığı query görevinin poll yanıtı: run'ın şu anki bütün history'si (flow'un sahibinden) ve query.
    /// Poller gittiyse query lane'e geri konur; history okunamazsa query başarısız olur ve poll boş döner.
    /// </summary>
    private async Task<PollWorkflowTaskQueueResponse> QueryTaskResponseAsync(string ns, StartedQuery query, string taskQueue, ServerCallContext context)
    {
        var lane = (await LanesAsync(context)).TryGet(query.Lane);
        if (context.CancellationToken.IsCancellationRequested)
        {
            lane?.ReturnQuery(query); // poller gitti: query bir sonrakine
            return new PollWorkflowTaskQueueResponse();
        }
        QueryHistory? read;
        try
        {
            // Sticky query: worker run'ı önbelleğinde tutuyor, history gönderilmez (Temporal: getHistoryForQueryTask).
            read = query.Task.Sticky
                ? new QueryHistory(query.Task.WorkflowType, query.Task.PreviousStartedEventId, [])
                : await ReadQueryHistoryAsync(query.Flow);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            lane?.FailQuery(query.Task.QueryId, "Query history could not be read.", ex);
            return new PollWorkflowTaskQueueResponse();
        }
        if (read is null)
        {
            lane?.FailQuery(query.Task.QueryId, "workflow execution not found");
            return new PollWorkflowTaskQueueResponse();
        }
        var history = new History();
        history.Events.AddRange(read.History);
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
                QueryId = query.Task.QueryId,
                Sticky = query.Lane.Kind == LaneKind.StickyTurn,
            }.ToByteString(),
            WorkflowExecution = Execution(query.Flow),
            WorkflowType = new Temporalio.Api.Common.V1.WorkflowType { Name = read.WorkflowType },
            PreviousStartedEventId = read.PreviousStartedEventId,
            Attempt = 1,
            History = history,
            Query = query.Task.Query,
            WorkflowExecutionTaskQueue = new Temporalio.Api.TaskQueue.V1.TaskQueue
            {
                Name = string.IsNullOrEmpty(query.Task.TaskQueue) ? taskQueue : query.Task.TaskQueue,
                Kind = TaskQueueKind.Normal,
            },
        };
    }

    /// <summary>Run'ın history'si: cell bu düğümdeyse yerel motordan, değilse sahibinden (iç ReadQueryHistory).</summary>
    private async ValueTask<QueryHistory?> ReadQueryHistoryAsync(FlowRef flow)
    {
        // Poller'ın iptaline bağlanmaz: okuma başladıysa yanıt yine de hazırlanır (sınırı kendi).
        using var bounded = new CancellationTokenSource(QueryHistoryLimit);
        FlowEngine engine;
        try
        {
            engine = await node.EngineForAsync(flow.Realm, flow.FlowId, bounded.Token);
        }
        catch (CellNotOwnedException ex) when (ex.OwnerAddress is { } owner)
        {
            return await peers.ReadQueryHistoryAsync(owner, flow, bounded.Token);
        }
        return await engine.ReadQueryHistoryAsync(flow, bounded.Token);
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
