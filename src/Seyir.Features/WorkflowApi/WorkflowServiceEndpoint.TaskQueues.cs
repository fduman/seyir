using Google.Protobuf.WellKnownTypes;
using Grpc.Core;
using Seyir.Core.Lanes;
using Seyir.Core.Ports;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.TaskQueue.V1;
using Temporalio.Api.WorkflowService.V1;

namespace Seyir.Features.WorkflowApi;

/// <summary>
/// Task queue gözlemi (Temporal: DescribeTaskQueue, ListTaskQueuePartitions). Her bölüm ayrı bir lane'dir ve başka bir
/// düğümde olabilir: istek her bölümün sahibine iletilir ve sonuçlar birleştirilir.
/// </summary>
public sealed partial class WorkflowServiceEndpoint
{
    /// <summary>Hızını bildirmeyen worker'ın hızı (Temporal: matching.defaultTaskDispatchRPS).</summary>
    private const double DefaultPollerRate = 100_000;

    /// <summary>
    /// Task queue'nun tek türünün (workflow ya da activity; sticky kuyruk da olur) son beş dakikada poll eden worker'ları,
    /// <c>ReportStats</c> ile backlog ve iş hızları, eski <c>IncludeTaskQueueStatus</c> ile backlog ipucu. Eski
    /// "enhanced" kip (sürümlere göre döküm) desteklenmez; backlog yaşı ve öncelik dökümü verilmez.
    /// </summary>
    public override async Task<DescribeTaskQueueResponse> DescribeTaskQueue(DescribeTaskQueueRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        string ns = NamespaceOf(request.Namespace);
        Require(!string.IsNullOrEmpty(request.TaskQueue?.Name), "TaskQueue is required.");
#pragma warning disable CS0612 // eski alanlar: Temporal hâlâ kabul ediyor
        if (request.ApiMode == DescribeTaskQueueMode.Enhanced)
        {
            throw new RpcException(new Status(StatusCode.Unimplemented, "DescribeTaskQueue enhanced mode is not supported by this Seyir server; use ReportStats."));
        }
        bool includeStatus = request.IncludeTaskQueueStatus;
#pragma warning restore CS0612
        string name = request.TaskQueue!.Name;
        bool sticky = request.TaskQueue.Kind == TaskQueueKind.Sticky;
        var kind = request.TaskQueueType switch
        {
            TaskQueueType.Unspecified or TaskQueueType.Workflow => sticky ? LaneKind.StickyTurn : LaneKind.Turn,
            TaskQueueType.Activity when !sticky => LaneKind.Step,
            TaskQueueType.Activity => throw new RpcException(new Status(StatusCode.InvalidArgument, "Sticky task queues have only workflow tasks.")),
            _ => throw new RpcException(new Status(StatusCode.InvalidArgument, $"TaskQueueType {request.TaskQueueType} is not supported.")),
        };
        Require(sticky ? IsValidStickyName(name) : LanePartitions.IsValidName(name), sticky ? "Invalid sticky task queue name." : "TaskQueue name is reserved.");
        var realm = await RealmAsync(ns, context);

        List<DescribeTaskQueueResponse> parts = [];
        if (peers.IsForwarded(context))
        {
            // Başka düğümün birleştirdiği tek bölüm: yalnızca bu düğümdeki lane (yeniden iletilmez).
            var key = LanePartitions.KeyOf(realm, name, kind, sticky ? 0 : peers.ForwardedPartition(context) ?? 0);
            if (!(await RouteLaneAsync(key, context)).IsLocal)
            {
                throw new RpcException(new Status(StatusCode.Unavailable, "Task queue partition moved; retry."));
            }
            parts.Add(ToResponse(await (await LanesAsync(context)).DescribeAsync(key, context.CancellationToken)));
        }
        else
        {
            var forward = request.Clone();
            forward.ReportStats = true; // birleştirmek için her bölümün sayıları
            int partitions = sticky ? 1 : LanePartitions.Count;
            for (int p = 0; p < partitions; p++)
            {
                var key = LanePartitions.KeyOf(realm, name, kind, p);
                var route = await RouteLaneAsync(key, context);
                if (route.IsLocal)
                {
                    parts.Add(ToResponse(await (await LanesAsync(context)).DescribeAsync(key, context.CancellationToken)));
                }
                else if (route.OwnerAddress is { } owner)
                {
                    parts.Add(await peers.ForwardAsync(owner, context, (client, options) => client.DescribeTaskQueueAsync(forward, options), p));
                }
                else
                {
                    throw new RpcException(new Status(StatusCode.Unavailable, "The owner of the task queue is not known yet; retry."));
                }
            }
        }

        var response = Merge(parts);
        long backlog = response.Stats?.ApproximateBacklogCount ?? 0;
        if (!request.ReportStats)
        {
            response.Stats = null;
        }
        if (includeStatus)
        {
#pragma warning disable CS0612
            response.TaskQueueStatus = new TaskQueueStatus
            {
                BacklogCountHint = backlog,
                RatePerSecond = DefaultPollerRate,
            };
#pragma warning restore CS0612
        }
        return response;
    }

    /// <summary>
    /// Task queue'nun workflow ve activity bölümleri ve sahiplerinin adresi (sahibi henüz bilinmeyen bölümde boş).
    /// </summary>
    public override async Task<ListTaskQueuePartitionsResponse> ListTaskQueuePartitions(ListTaskQueuePartitionsRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        string ns = NamespaceOf(request.Namespace);
        Require(!string.IsNullOrEmpty(request.TaskQueue?.Name), "TaskQueue is required.");
        string name = request.TaskQueue!.Name;
        Require(LanePartitions.IsValidName(name), "TaskQueue name is reserved.");
        var realm = await RealmAsync(ns, context);
        var response = new ListTaskQueuePartitionsResponse();
        for (int p = 0; p < LanePartitions.Count; p++)
        {
            response.WorkflowTaskQueuePartitions.Add(await PartitionAsync(LanePartitions.KeyOf(realm, name, LaneKind.Turn, p), context));
            response.ActivityTaskQueuePartitions.Add(await PartitionAsync(LanePartitions.KeyOf(realm, name, LaneKind.Step, p), context));
        }
        return response;
    }

    private async Task<TaskQueuePartitionMetadata> PartitionAsync(LaneKey key, ServerCallContext context)
    {
        var route = await RouteLaneAsync(key, context);
        return new TaskQueuePartitionMetadata
        {
            Key = key.Name,
            OwnerHostName = route.IsLocal ? node.Options.Address : route.OwnerAddress ?? "",
        };
    }

    private static DescribeTaskQueueResponse ToResponse(LaneDescription lane)
    {
        var response = new DescribeTaskQueueResponse
        {
            Stats = new TaskQueueStats
            {
                ApproximateBacklogCount = lane.BacklogCount,
                TasksAddRate = (float)lane.AddRate,
                TasksDispatchRate = (float)lane.DispatchRate,
            },
        };
        foreach (var poller in lane.Pollers)
        {
            response.Pollers.Add(new PollerInfo
            {
                Identity = poller.Identity,
                LastAccessTime = Timestamp.FromDateTimeOffset(poller.LastAccess),
                RatePerSecond = poller.RatePerSecond > 0 ? poller.RatePerSecond : DefaultPollerRate,
            });
        }
        return response;
    }

    /// <summary>Bölümlerin gözlemi tek yanıtta: aynı worker bir kez (en son poll'u), sayılar toplanır.</summary>
    private static DescribeTaskQueueResponse Merge(List<DescribeTaskQueueResponse> parts)
    {
        if (parts.Count == 1)
        {
            return parts[0];
        }
        var pollers = new Dictionary<string, PollerInfo>();
        var stats = new TaskQueueStats();
        foreach (var part in parts)
        {
            foreach (var poller in part.Pollers)
            {
                if (!pollers.TryGetValue(poller.Identity, out var seen) || seen.LastAccessTime.ToDateTimeOffset() < poller.LastAccessTime.ToDateTimeOffset())
                {
                    pollers[poller.Identity] = poller;
                }
            }
            if (part.Stats is { } s)
            {
                stats.ApproximateBacklogCount += s.ApproximateBacklogCount;
                stats.TasksAddRate += s.TasksAddRate;
                stats.TasksDispatchRate += s.TasksDispatchRate;
            }
        }
        var merged = new DescribeTaskQueueResponse { Stats = stats };
        merged.Pollers.AddRange(pollers.Values.OrderByDescending(p => p.LastAccessTime.ToDateTimeOffset()));
        return merged;
    }
}
