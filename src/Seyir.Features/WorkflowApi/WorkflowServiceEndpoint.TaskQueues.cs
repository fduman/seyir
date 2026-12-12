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
    /// <c>ReportStats</c> ile backlog ve iş hızları, eski <c>IncludeTaskQueueStatus</c> ile backlog ipucu. Eski "enhanced"
    /// kip (Temporal CLI'ın varsayılanı) sürümsüz worker'lar için desteklenir: istenen türlerin (verilmezse workflow ve
    /// activity) döküm <c>VersionsInfo[""]</c> altındadır; Seyir'de sürümlü worker olmadığından istenen build ID'leri boş
    /// döner. Backlog yaşı ve öncelik dökümü verilmez.
    /// </summary>
    public override async Task<DescribeTaskQueueResponse> DescribeTaskQueue(DescribeTaskQueueRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        string ns = NamespaceOf(request.Namespace);
        Require(!string.IsNullOrEmpty(request.TaskQueue?.Name), "TaskQueue is required.");
        string name = request.TaskQueue!.Name;
        bool sticky = request.TaskQueue.Kind == TaskQueueKind.Sticky;
        Require(sticky ? IsValidStickyName(name) : LanePartitions.IsValidName(name), sticky ? "Invalid sticky task queue name." : "TaskQueue name is reserved.");
        var realm = await RealmAsync(ns, context);
#pragma warning disable CS0612 // eski alanlar: Temporal hâlâ kabul ediyor
        if (request.ApiMode == DescribeTaskQueueMode.Enhanced)
        {
            return await DescribeEnhancedAsync(request, realm, ns, name, sticky, context);
        }
        bool includeStatus = request.IncludeTaskQueueStatus;
#pragma warning restore CS0612
        if (request.TaskQueueType == TaskQueueType.Nexus)
        {
            // Nexus yok: poller'ı ve işi olmayan bir kuyruk (Python worker başlarken sorar).
            return new DescribeTaskQueueResponse { Stats = request.ReportStats ? new TaskQueueStats() : null };
        }
        var response = await DescribeKindAsync(realm, ns, name, KindOf(request.TaskQueueType, sticky), sticky, context);
        long backlog = response.Stats?.ApproximateBacklogCount ?? 0;
        if (!request.ReportStats)
        {
            response.Stats = null;
            response.StatsByPriorityKey.Clear();
        }
        if (includeStatus)
        {
#pragma warning disable CS0612
            response.TaskQueueStatus = new TaskQueueStatus { BacklogCountHint = backlog, RatePerSecond = DefaultPollerRate };
#pragma warning restore CS0612
        }
        return response;
    }

#pragma warning disable CS0612
    private async Task<DescribeTaskQueueResponse> DescribeEnhancedAsync(DescribeTaskQueueRequest request, Core.RealmId realm, string ns,
        string name, bool sticky, ServerCallContext context)
    {
        var types = request.TaskQueueTypes.Count > 0
            ? request.TaskQueueTypes.Distinct().ToList()
            : sticky ? [TaskQueueType.Workflow] : [TaskQueueType.Workflow, TaskQueueType.Activity];
        var unversioned = new TaskQueueVersionInfo();
        foreach (var type in types)
        {
            if (type == TaskQueueType.Nexus)
            {
                unversioned.TypesInfo[(int)type] = new TaskQueueTypeInfo { Stats = request.ReportStats ? new TaskQueueStats() : null };
                continue;
            }
            var part = await DescribeKindAsync(realm, ns, name, KindOf(type, sticky), sticky, context);
            var info = new TaskQueueTypeInfo { Stats = request.ReportStats ? part.Stats : null };
            if (request.ReportPollers)
            {
                info.Pollers.AddRange(part.Pollers);
            }
            unversioned.TypesInfo[(int)type] = info;
        }
        var response = new DescribeTaskQueueResponse();
        var versions = request.Versions;
        if (versions is null || versions.Unversioned || versions.AllActive)
        {
            response.VersionsInfo[""] = unversioned;
        }
        foreach (string buildId in versions?.BuildIds ?? [])
        {
            if (buildId.Length > 0)
            {
                response.VersionsInfo[buildId] = new TaskQueueVersionInfo(); // Seyir'de sürümlü worker yok
            }
        }
        return response;
    }
#pragma warning restore CS0612

    private static LaneKind KindOf(TaskQueueType type, bool sticky) => type switch
    {
        TaskQueueType.Unspecified or TaskQueueType.Workflow => sticky ? LaneKind.StickyTurn : LaneKind.Turn,
        TaskQueueType.Activity when !sticky => LaneKind.Step,
        TaskQueueType.Activity => throw new RpcException(new Status(StatusCode.InvalidArgument, "Sticky task queues have only workflow tasks.")),
        _ => throw new RpcException(new Status(StatusCode.InvalidArgument, $"TaskQueueType {type} is not supported.")),
    };

    /// <summary>
    /// Bir türün bütün bölümlerinin gözlemi (poller'lar ve istatistikler birlikte). Her bölüm sahibinde okunur: başka
    /// düğümdeki bölüm için tek türlük bir istek iletilir; iletilmiş istek yalnızca bu düğümdeki bölümü okur.
    /// </summary>
    private async Task<DescribeTaskQueueResponse> DescribeKindAsync(Core.RealmId realm, string ns, string name, LaneKind kind, bool sticky,
        ServerCallContext context)
    {
        if (peers.IsForwarded(context))
        {
            var key = LanePartitions.KeyOf(realm, name, kind, sticky ? 0 : peers.ForwardedPartition(context) ?? 0);
            if (!(await RouteLaneAsync(key, context)).IsLocal)
            {
                throw new RpcException(new Status(StatusCode.Unavailable, "Task queue partition moved; retry."));
            }
            return ToResponse(await (await LanesAsync(context)).DescribeAsync(key, context.CancellationToken));
        }
        var forward = new DescribeTaskQueueRequest
        {
            Namespace = ns,
            TaskQueue = new TaskQueue { Name = name, Kind = sticky ? TaskQueueKind.Sticky : TaskQueueKind.Normal },
            TaskQueueType = kind == LaneKind.Step ? TaskQueueType.Activity : TaskQueueType.Workflow,
            ReportStats = true,
        };
        List<DescribeTaskQueueResponse> parts = [];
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
        return Merge(parts);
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
        // Temporal: seviye başına sayılar (anahtar priority_key; önceliksiz işler varsayılan seviyede, 3).
        foreach (var level in lane.Levels)
        {
            response.StatsByPriorityKey[level.Level] = new TaskQueueStats
            {
                ApproximateBacklogCount = level.BacklogCount,
                TasksAddRate = (float)level.AddRate,
                TasksDispatchRate = (float)level.DispatchRate,
            };
        }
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
        var byKey = new SortedDictionary<int, TaskQueueStats>();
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
            foreach (var (key, level) in part.StatsByPriorityKey)
            {
                var sum = byKey.TryGetValue(key, out var known) ? known : byKey[key] = new TaskQueueStats();
                sum.ApproximateBacklogCount += level.ApproximateBacklogCount;
                sum.TasksAddRate += level.TasksAddRate;
                sum.TasksDispatchRate += level.TasksDispatchRate;
            }
        }
        var merged = new DescribeTaskQueueResponse { Stats = stats };
        merged.StatsByPriorityKey.Add(byKey);
        merged.Pollers.AddRange(pollers.Values.OrderByDescending(p => p.LastAccessTime.ToDateTimeOffset()));
        return merged;
    }
}
