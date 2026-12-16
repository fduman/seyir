using Google.Protobuf.WellKnownTypes;
using Grpc.Core;
using Seyir.Core.Flows;
using Seyir.Core.Lanes;
using Seyir.Core.Ports;
using Seyir.Features.Node;
using Seyir.Protocol.Node;
using WireStep = Seyir.Protocol.Node.StartedStep;
using WireTurn = Seyir.Protocol.Node.StartedTurn;

namespace Seyir.Features.WorkflowApi;

/// <summary>
/// Düğümler arası iç servis (Temporal: matching AddTask ve history RecordTaskStarted). Yalnızca diğer düğümler
/// çağırır. Bu düğüm istenen lane'in ya da cell'in sahibi değilse (halkalar henüz yakınsamadı) istek yerine
/// getirilmez ve Unavailable döner: çağıran işi kuyrukta tutup yeniden dener; burada bir daha iletilmez.
/// </summary>
/// <remarks>Yalnızca iç porttan gelen istekler kabul edilir (SDK portundan gelen çağrı PermissionDenied).</remarks>
public sealed class NodeServiceEndpoint(SeyirNode node, PeerClients peers, Diagnostics.NodeLoadMonitor load) : NodeService.NodeServiceBase
{
    /// <summary>Motorda başlatmanın üst sınırı.</summary>
    private static readonly TimeSpan StartLimit = TimeSpan.FromSeconds(10);

    public override async Task<OfferTaskResponse> OfferTask(OfferTaskRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        RequireInternal(context);
        if (request.Record is null)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "Record is required."));
        }
        if (request.Record.WorkCase == Protocol.Persistence.DispatchRecord.WorkOneofCase.None)
        {
            // Daha yeni bir düğümün iş türü: gönderen Unimplemented'ı geçici sayar ve işi erteler (park etmez).
            throw new RpcException(new Status(StatusCode.Unimplemented, "Dispatch kind is not known to this node."));
        }
        try
        {
            if (!LanePartitions.IsValidPartition(request.Partition))
            {
                throw new RpcException(new Status(StatusCode.InvalidArgument, "Invalid partition."));
            }
            var key = LaneRegistry.KeyOf(request.Record, request.Partition);
            if (!(await node.RouteLaneAsync(key, context.CancellationToken)).IsLocal)
            {
                // Lane'i burada açmak doğru sahibin epoch'unu fence'lerdi ve iş onun belleğindeki backlog'a hiç girmezdi.
                throw new RpcException(new Status(StatusCode.Unavailable, "Task queue is not owned by this node."));
            }
            var lanes = await node.LanesAsync(context.CancellationToken);
            // Sticky lane işi alamıyorsa gönderen işi normal kuyruğa verir (Temporal: StickyWorkerUnavailable).
            var lane = key.Kind == LaneKind.StickyTurn
                ? lanes.StickyLane(key) ?? throw new RpcException(new Status(StatusCode.FailedPrecondition, "Sticky worker unavailable."))
                : lanes.Get(key);
            await lane.OfferAsync(request.Record, context.CancellationToken);
            return new OfferTaskResponse();
        }
        catch (LaneBusyException ex)
        {
            throw new RpcException(new Status(StatusCode.ResourceExhausted, ex.Message)); // sahip var, yazarı dolu
        }
        catch (Exception ex) when (IsTransient(ex))
        {
            throw new RpcException(new Status(StatusCode.Unavailable, ex.Message));
        }
    }

    public override async Task<StartTaskResponse> StartTask(StartTaskRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        RequireInternal(context);
        if (request.Record is null)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "Record is required."));
        }
        try
        {
            var flow = FlowTaskStarter.FlowOf(request.Record);
            var engine = await node.EngineForAsync(flow.Realm, flow.FlowId, context.CancellationToken);
            // Başlatma çağıranın iptaline bağlanmaz (motorda başlamış işin yanıtı yarıda kalmasın); kendi sınırı var.
            using var bounded = new CancellationTokenSource(StartLimit);
            var started = await FlowTaskStarter.StartAsync(engine, request.Record, new PollRequest(request.Identity, request.RequestId), bounded.Token);
            return started switch
            {
                Core.Lanes.StartedTurn turn => new StartTaskResponse { Turn = ToWire(turn) },
                Core.Lanes.StartedStep step => new StartTaskResponse
                {
                    Step = new WireStep
                    {
                        WorkflowType = step.WorkflowType,
                        Step = step.Step,
                        StartedTime = Timestamp.FromDateTimeOffset(step.StartedTime),
                        Priority = step.Priority,
                    },
                },
                _ => new StartTaskResponse(), // bayat
            };
        }
        catch (TaskHeldException ex)
        {
            // Bir workflow kuralı run'ı durduruyor: lane işi bekletir (yeniden denemez); eski düğüm bunu Unavailable sayar.
            throw new RpcException(new Status(StatusCode.Unavailable, ex.Message), new Metadata { { PeerClients.HeldTrailer, "1" } });
        }
        catch (Exception ex) when (IsTransient(ex))
        {
            throw new RpcException(new Status(StatusCode.Unavailable, ex.Message));
        }
    }

    public override async Task<DeliverResponse> Deliver(Delivery request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        RequireInternal(context);
        if (!Guid.TryParseExact(request.RealmId, "N", out var realm) || string.IsNullOrEmpty(request.FlowId)
            || (request.RunId.Length > 0 && !Guid.TryParse(request.RunId, System.Globalization.CultureInfo.InvariantCulture, out _)))
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "Invalid delivery."));
        }
        if (request.WorkCase == Delivery.WorkOneofCase.None)
        {
            // Daha yeni bir düğümün teslim türü: gönderen Unimplemented'ı geçici sayar ve teslimi erteler (park etmez).
            throw new RpcException(new Status(StatusCode.Unimplemented, "Delivery kind is not known to this node."));
        }
        try
        {
            // Yalnızca bu düğümün cell'i: sahip değilse Unavailable (çağıran yeniden dener; burada bir daha iletilmez).
            var engine = await node.EngineForAsync(new Core.RealmId(realm), request.FlowId, context.CancellationToken);
            return await RelayTarget.ApplyAsync(engine, request, context.CancellationToken);
        }
        catch (Exception ex) when (IsTransient(ex))
        {
            throw new RpcException(new Status(StatusCode.Unavailable, ex.Message));
        }
    }

    public override async Task<OfferQueryResponse> OfferQuery(OfferQueryRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        RequireInternal(context);
        if (!Guid.TryParseExact(request.RealmId, "N", out var realm) || request.Task is null || string.IsNullOrEmpty(request.Task.QueryId)
            || !Guid.TryParse(request.Task.RunId, System.Globalization.CultureInfo.InvariantCulture, out var runId)
            || !LanePartitions.IsValidName(request.TaskQueue) || !LanePartitions.IsValidPartition(request.Partition))
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "Invalid query offer."));
        }
        var key = request.Task.Sticky
            ? new LaneKey(new Core.RealmId(realm), request.TaskQueue, LaneKind.StickyTurn)
            : LanePartitions.KeyOf(new Core.RealmId(realm), request.TaskQueue, LaneKind.Turn, request.Partition);
        try
        {
            if (!(await node.RouteLaneAsync(key, context.CancellationToken)).IsLocal)
            {
                throw new RpcException(new Status(StatusCode.Unavailable, "Task queue is not owned by this node."));
            }
            var lanes = await node.LanesAsync(context.CancellationToken);
            var lane = request.Task.Sticky
                ? lanes.StickyLane(key) ?? throw new NoRecentPollerException("Sticky worker unavailable.")
                : lanes.Get(key);
            var flow = new Core.FlowRef(new Core.RealmId(realm), request.Task.FlowId, runId);
            DateTime? deadline = context.Deadline == DateTime.MaxValue ? null : context.Deadline;
            var result = await lane.QueryAsync(flow, request.Task, deadline, context.CancellationToken);
            return new OfferQueryResponse { Result = result };
        }
        catch (OperationCanceledException) when (context.CancellationToken.IsCancellationRequested)
        {
            throw new RpcException(new Status(StatusCode.DeadlineExceeded, "No worker answered the query in time."));
        }
        catch (NoRecentPollerException ex)
        {
            throw new RpcException(new Status(StatusCode.FailedPrecondition, ex.Message));
        }
        catch (QueryLimitExceededException ex)
        {
            throw new RpcException(new Status(StatusCode.ResourceExhausted, ex.Message));
        }
        catch (Exception ex) when (IsTransient(ex) || ex is QueryTaskFailedException)
        {
            throw new RpcException(new Status(StatusCode.Unavailable, ex.Message));
        }
    }

    public override async Task<OfferNexusResponse> OfferNexus(OfferNexusRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        RequireInternal(context);
        if (!Guid.TryParseExact(request.RealmId, "N", out var realm) || string.IsNullOrEmpty(request.Task?.TaskId) || request.Task.Request is null
            || request.Timeout is null || !LanePartitions.IsValidName(request.TaskQueue) || !LanePartitions.IsValidPartition(request.Partition))
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "Invalid Nexus offer."));
        }
        var key = LanePartitions.KeyOf(new Core.RealmId(realm), request.TaskQueue, LaneKind.Nexus, request.Partition);
        NexusOfferResult result;
        try
        {
            if (!(await node.RouteLaneAsync(key, context.CancellationToken)).IsLocal)
            {
                throw new RpcException(new Status(StatusCode.Unavailable, "Task queue is not owned by this node."));
            }
            result = await (await node.LanesAsync(context.CancellationToken)).Get(key)
                .OfferNexusAsync(request.Task, request.Timeout.ToTimeSpan(), context.CancellationToken);
        }
        catch (LaneBusyException ex)
        {
            throw new RpcException(new Status(StatusCode.ResourceExhausted, ex.Message));
        }
        catch (Exception ex) when (IsTransient(ex))
        {
            throw new RpcException(new Status(StatusCode.Unavailable, ex.Message));
        }
        return result switch
        {
            { TimedOut: true } => new OfferNexusResponse { Timeout = new OfferNexusResponse.Types.Timeout { Delivered = result.Delivered } },
            { HandlerError: { } error } => new OfferNexusResponse { HandlerError = error },
            { Failure: { } failure } => new OfferNexusResponse { Failure = failure },
            _ => new OfferNexusResponse { Response = result.Response ?? new() },
        };
    }

    public override async Task<ReadQueryHistoryResponse> ReadQueryHistory(ReadQueryHistoryRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        RequireInternal(context);
        if (!Guid.TryParseExact(request.RealmId, "N", out var realm) || string.IsNullOrEmpty(request.FlowId)
            || !Guid.TryParse(request.RunId, System.Globalization.CultureInfo.InvariantCulture, out var runId))
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "Invalid history request."));
        }
        try
        {
            // Yalnızca bu düğümün cell'i: sahip değilse Unavailable (çağıran query'yi başarısız sayar, istemci yeniden dener).
            var engine = await node.EngineForAsync(new Core.RealmId(realm), request.FlowId, context.CancellationToken);
            var read = await engine.ReadQueryHistoryAsync(new Core.FlowRef(new Core.RealmId(realm), request.FlowId, runId), context.CancellationToken);
            if (read is null)
            {
                return new ReadQueryHistoryResponse();
            }
            var response = new ReadQueryHistoryResponse { Found = true, WorkflowType = read.WorkflowType, PreviousStartedEventId = read.PreviousStartedEventId };
            response.History.AddRange(read.History);
            return response;
        }
        catch (Exception ex) when (IsTransient(ex))
        {
            throw new RpcException(new Status(StatusCode.Unavailable, ex.Message));
        }
    }

    /// <summary>Lane'in teşhis gözlemi; bu düğüm lane'in sahibi değilse <c>hosted=false</c> (lane burada açılmaz).</summary>
    public override async Task<DescribeLaneResponse> DescribeLane(DescribeLaneRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        RequireInternal(context);
        if (!Guid.TryParseExact(request.RealmId, "N", out var realm) || !LanePartitions.IsValidName(request.TaskQueue)
            || !LanePartitions.IsValidPartition(request.Partition))
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "RealmId, TaskQueue and Partition must be valid."));
        }
        var key = LanePartitions.KeyOf(new Core.RealmId(realm), request.TaskQueue, Diagnostics.TaskQueueDiagnostics.LaneKindOf(request.Kind), request.Partition);
        if (!(await node.RouteLaneAsync(key, context.CancellationToken)).IsLocal)
        {
            return new DescribeLaneResponse { Hosted = false };
        }
        var lane = await (await node.LanesAsync(context.CancellationToken)).DescribeAsync(key, context.CancellationToken);
        return new DescribeLaneResponse { Hosted = true, Stats = Diagnostics.TaskQueueDiagnostics.ToWire(lane) };
    }

    /// <summary>Bu düğümün son yük örnekleri (yönetim servisinin küme analizi).</summary>
    public override Task<DescribeLoadResponse> DescribeLoad(DescribeLoadRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        RequireInternal(context);
        var self = node.Snapshot();
        var response = new DescribeLoadResponse { NodeId = self.NodeId, SessionId = self.SessionId.ToString("N", System.Globalization.CultureInfo.InvariantCulture) };
        response.Samples.AddRange(load.Recent(request.MaxSamples).Select(Diagnostics.ClusterDiagnostics.ToWire));
        return Task.FromResult(response);
    }

    /// <summary>Kapanan bir düğüm ayrıldı: üyelik heartbeat beklemeden yeniden okunur (sahiplik kararı yine üyelikten).</summary>
    public override Task<RefreshMembershipResponse> RefreshMembership(RefreshMembershipRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(context);
        RequireInternal(context);
        node.RefreshMembership();
        return Task.FromResult(new RefreshMembershipResponse());
    }

    public override Task<DescribeNodeResponse> DescribeNode(DescribeNodeRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(context);
        RequireInternal(context);
        return Task.FromResult(ClusterDescriber.ToWire(node.Snapshot()));
    }

    private static WireTurn ToWire(Core.Lanes.StartedTurn turn)
    {
        var wire = new WireTurn
        {
            WorkflowType = turn.WorkflowType,
            ScheduledEventId = turn.ScheduledEventId,
            StartedEventId = turn.StartedEventId,
            Attempt = turn.Attempt,
            PreviousStartedEventId = turn.PreviousStartedEventId,
            ScheduledTime = Timestamp.FromDateTimeOffset(turn.ScheduledTime),
            StartedTime = Timestamp.FromDateTimeOffset(turn.StartedTime),
            TaskQueue = turn.TaskQueue,
            Continuation = turn.Continuation,
        };
        wire.History.AddRange(turn.History);
        if (turn.Messages is { } messages)
        {
            wire.Messages.AddRange(messages);
        }
        if (turn.Queries is { } queries)
        {
            foreach (var (id, query) in queries)
            {
                wire.Queries.Add(id, query);
            }
        }
        return wire;
    }

    private void RequireInternal(ServerCallContext context)
    {
        if (!peers.IsInternal(context))
        {
            throw new RpcException(new Status(StatusCode.PermissionDenied, "The node service is only served on the internal port."));
        }
    }

    /// <summary>
    /// Sahiplik, erişilebilirlik ya da belirsiz sonuç (zaman aşımı, commit'i bilinmeyen yazı): çağıran yeniden dener.
    /// Yerel dispatch'in geçici saydıklarıyla aynı küme; yoksa uzak lane'deki geçici bir hata sağlıklı işi park ettirirdi.
    /// </summary>
    private static bool IsTransient(Exception ex) => ex is CellNotOwnedException or NodeUnavailableException or CellLostException
        or LaneLostException or LaneUnavailableException or TaskStartUnavailableException
        or TimeoutException or CommitOutcomeUnknownException or OperationCanceledException or RelayUnavailableException;
}
