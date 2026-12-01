using System.Text;
using Grpc.Core;
using Seyir.Core;
using Seyir.Core.Visibility;
using Seyir.Core.Workers;
using Seyir.Features.Node;
using Temporalio.Api.Worker.V1;
using Temporalio.Api.WorkflowService.V1;

namespace Seyir.Features.WorkflowApi;

/// <summary>
/// Worker heartbeat'leri (Temporal: RecordWorkerHeartbeat, ListWorkers, DescribeWorker, CountWorkers). Bir namespace'in
/// kaydı tek düğümde, bellekte (<see cref="SeyirNode.Workers"/>); istek o düğüme iletilir. Heartbeat gelmeyen worker
/// birkaç dakika sonra düşer.
/// </summary>
public sealed partial class WorkflowServiceEndpoint
{
    /// <summary>ListWorkers'ın varsayılan sayfası.</summary>
    private const int DefaultWorkersPageSize = 100;

    /// <summary>ListWorkers'ın en büyük sayfası.</summary>
    private const int MaxWorkersPageSize = 1000;

    /// <summary>Bir istekteki en çok heartbeat.</summary>
    private const int MaxHeartbeatsPerRequest = 100;

    /// <summary>Bir heartbeat'in en büyük boyutu (bayt).</summary>
    private const int MaxHeartbeatBytes = 64 * 1024;

    /// <summary>ShutdownWorker'daki son heartbeat'in kayda iletilmesi için süre (kapanışı bekletmesin).</summary>
    private static readonly TimeSpan ShutdownHeartbeatTimeout = TimeSpan.FromSeconds(5);

    public override async Task<RecordWorkerHeartbeatResponse> RecordWorkerHeartbeat(RecordWorkerHeartbeatRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        Require(request.WorkerHeartbeat.Count <= MaxHeartbeatsPerRequest, $"At most {MaxHeartbeatsPerRequest} worker heartbeats per request.");
        foreach (var heartbeat in request.WorkerHeartbeat)
        {
            ValidateHeartbeat(heartbeat);
        }
        var realm = await RealmAsync(request.Namespace, context);
        return await OnWorkerRegistryAsync(realm, context, () =>
        {
            node.Workers.Record(realm, request.WorkerHeartbeat);
            return new RecordWorkerHeartbeatResponse();
        }, (client, options) => client.RecordWorkerHeartbeatAsync(request, options));
    }

    public override async Task<ListWorkersResponse> ListWorkers(ListWorkersRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        Require(request.PageSize >= 0, "PageSize must not be negative.");
        var realm = await RealmAsync(request.Namespace, context);
        return await OnWorkerRegistryAsync(realm, context, () =>
        {
            int size = request.PageSize == 0 ? DefaultWorkersPageSize : Math.Min(request.PageSize, MaxWorkersPageSize);
            string? after = request.NextPageToken.IsEmpty ? null : Encoding.UTF8.GetString(request.NextPageToken.Span);
            var (workers, next) = WorkerQueryCall(() => node.Workers.List(realm, request.Query, size, after));
            var response = new ListWorkersResponse
            {
                NextPageToken = next is null ? Google.Protobuf.ByteString.Empty : Google.Protobuf.ByteString.CopyFromUtf8(next),
            };
            foreach (var worker in workers)
            {
#pragma warning disable CS0612 // workers_info eski SDK'lar için (Python SDK testi okuyor)
                response.WorkersInfo.Add(new WorkerInfo { WorkerHeartbeat = worker });
#pragma warning restore CS0612
                response.Workers.Add(ListInfo(worker));
            }
            return response;
        }, (client, options) => client.ListWorkersAsync(request, options));
    }

    public override async Task<DescribeWorkerResponse> DescribeWorker(DescribeWorkerRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        Require(!string.IsNullOrEmpty(request.WorkerInstanceKey), "WorkerInstanceKey is required.");
        var realm = await RealmAsync(request.Namespace, context);
        return await OnWorkerRegistryAsync(realm, context, () => node.Workers.Describe(realm, request.WorkerInstanceKey) is { } heartbeat
                ? new DescribeWorkerResponse { WorkerInfo = new WorkerInfo { WorkerHeartbeat = heartbeat } }
                : throw new RpcException(new Status(StatusCode.NotFound, "worker not found")),
            (client, options) => client.DescribeWorkerAsync(request, options));
    }

    public override async Task<CountWorkersResponse> CountWorkers(CountWorkersRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        var realm = await RealmAsync(request.Namespace, context);
        return await OnWorkerRegistryAsync(realm, context,
            () => new CountWorkersResponse { Count = WorkerQueryCall(() => node.Workers.Count(realm, request.Query)) },
            (client, options) => client.CountWorkersAsync(request, options));
    }

    /// <summary>
    /// Kapanan worker'ın son heartbeat'i (ShutdownWorker'da gelir); kısa bir süreyle kayda iletilir, hata yutulur (worker
    /// heartbeat göndermezse zaten süresi dolunca düşer).
    /// </summary>
    private async ValueTask RecordShutdownHeartbeatAsync(ShutdownWorkerRequest request, ServerCallContext context)
    {
        if (request.WorkerHeartbeat is not { } original || peers.IsForwarded(context))
        {
            return;
        }
        var heartbeat = original;
        if (string.IsNullOrEmpty(heartbeat.WorkerInstanceKey) && !string.IsNullOrEmpty(request.WorkerInstanceKey))
        {
            heartbeat = original.Clone();
            heartbeat.WorkerInstanceKey = request.WorkerInstanceKey;
        }
        try
        {
            ValidateHeartbeat(heartbeat);
            if (await node.Namespaces.FindAsync(NamespaceOf(request.Namespace), context.CancellationToken) is not { } registered)
            {
                return;
            }
            var realm = registered.Id;
            var forward = new RecordWorkerHeartbeatRequest { Namespace = request.Namespace, Identity = request.Identity, WorkerHeartbeat = { heartbeat } };
            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(context.CancellationToken);
            timeout.CancelAfter(ShutdownHeartbeatTimeout);
            var route = await node.RouteLaneAsync(SeyirNode.WorkerRegistryLane(realm), timeout.Token);
            if (route.IsLocal)
            {
                node.Workers.Record(realm, [heartbeat]);
            }
            else if (route.OwnerAddress is { } owner)
            {
                await peers.ForwardAsync(owner, context, (client, options) => client.RecordWorkerHeartbeatAsync(forward, options),
                    cancellation: timeout.Token);
            }
        }
#pragma warning disable CA1031 // en iyi çaba: kapanış heartbeat'i hiçbir hatada ShutdownWorker'ı başarısız kılmaz
        catch (Exception)
#pragma warning restore CA1031
        {
        }
    }

    /// <summary>Heartbeat'in sınırları: anahtar kimlik boyutunda, heartbeat <see cref="MaxHeartbeatBytes"/> içinde.</summary>
    private void ValidateHeartbeat(WorkerHeartbeat heartbeat)
    {
        Require(Encoding.UTF8.GetByteCount(heartbeat.WorkerInstanceKey) <= node.Options.Engine.MachineLimits.MaxIdBytes,
            "WorkerInstanceKey exceeds size limit.");
        Require(heartbeat.CalculateSize() <= MaxHeartbeatBytes, "Worker heartbeat exceeds size limit.");
    }

    /// <summary>İşlem kaydın sahibinde: bu düğümse yerelde, değilse sahibine iletilir.</summary>
    private async Task<TResponse> OnWorkerRegistryAsync<TResponse>(RealmId realm, ServerCallContext context, Func<TResponse> local,
        Func<WorkflowService.WorkflowServiceClient, CallOptions, AsyncUnaryCall<TResponse>> forward)
    {
        var route = await RouteLaneAsync(SeyirNode.WorkerRegistryLane(realm), context);
        if (route.IsLocal)
        {
            return local();
        }
        if (route.OwnerAddress is { } owner && !peers.IsForwarded(context))
        {
            return await peers.ForwardAsync(owner, context, forward);
        }
        throw new RpcException(new Status(StatusCode.Unavailable, "The owner of the worker registry is not known yet; retry."));
    }

    private static T WorkerQueryCall<T>(Func<T> call)
    {
        try
        {
            return call();
        }
        catch (VisibilityQueryException ex)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, ex.Message));
        }
    }

    private static WorkerListInfo ListInfo(WorkerHeartbeat h) => new()
    {
        WorkerInstanceKey = h.WorkerInstanceKey,
        WorkerIdentity = h.WorkerIdentity,
        TaskQueue = h.TaskQueue,
        DeploymentVersion = h.DeploymentVersion,
        SdkName = h.SdkName,
        SdkVersion = h.SdkVersion,
        Status = h.Status,
        StartTime = h.StartTime,
        HostName = h.HostInfo?.HostName ?? "",
        WorkerGroupingKey = h.HostInfo?.WorkerGroupingKey ?? "",
        ProcessId = h.HostInfo?.ProcessId ?? "",
        Plugins = { h.Plugins },
        Drivers = { h.Drivers },
    };
}
