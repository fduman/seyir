using Google.Protobuf.WellKnownTypes;
using Grpc.Core;
using Seyir.Features.WorkflowApi;
using Seyir.Protocol.Admin;
using Seyir.Protocol.Node;

namespace Seyir.Features.Diagnostics;

/// <summary>
/// Küme darboğaz analizi (yönetim servisinin <c>AnalyzeCluster</c>'ı): küme görüntüsü <see cref="ClusterDescriber"/>'dan,
/// her ulaşılabilir üyenin yük örnekleri iç porttan (<c>DescribeLoad</c>; bu düğüm için doğrudan
/// <see cref="NodeLoadMonitor"/>). Kurallar <see cref="ClusterRules"/>. Yükü okunamayan üye analizi başarısız kılmaz.
/// </summary>
public sealed class ClusterDiagnostics(ClusterDescriber describer, PeerClients peers, NodeLoadMonitor monitor, TimeProvider? time = null)
{
    private static readonly TimeSpan PeerTimeout = TimeSpan.FromSeconds(3);

    private readonly TimeProvider _time = time ?? TimeProvider.System;

    public async Task<AnalyzeClusterResponse> AnalyzeAsync(int maxSamples, CancellationToken ct)
    {
        DescribeClusterResponse cluster;
        try
        {
            cluster = await describer.DescribeAsync(ct);
        }
        catch (OperationCanceledException) when (!ct.IsCancellationRequested)
        {
            throw new RpcException(new Status(StatusCode.Unavailable, "Cluster view timed out; retry."));
        }
        var loads = await Task.WhenAll(cluster.Members.Select(m => LoadOfAsync(cluster, m, ct)));
        var response = new AnalyzeClusterResponse { AnsweredBy = cluster.AnsweredBy, Time = Timestamp.FromDateTimeOffset(_time.GetUtcNow()) };
        response.Findings.AddRange(ClusterRules.Evaluate(cluster, loads));
        foreach (var load in loads)
        {
            if (maxSamples > 0 && load.Samples.Count > maxSamples)
            {
                var keep = load.Samples.Skip(load.Samples.Count - maxSamples).ToList();
                load.Samples.Clear();
                load.Samples.AddRange(keep);
            }
            response.Nodes.Add(load);
        }
        return response;
    }

    private async Task<NodeLoad> LoadOfAsync(DescribeClusterResponse cluster, MemberInfo member, CancellationToken ct)
    {
        var load = new NodeLoad { NodeId = member.NodeId, Address = member.Address };
        if (member.Reachability != Reachability.Reachable)
        {
            load.Error = "Düğüme ulaşılamadı.";
            return load;
        }
        if (member.NodeId == cluster.AnsweredBy)
        {
            load.Observed = true;
            load.Samples.AddRange(monitor.Recent().Select(ToWire));
            return load;
        }
        try
        {
            var answer = await peers.DescribeLoadAsync(member.Address, new DescribeLoadRequest(), PeerTimeout, ct);
            if (answer.NodeId != member.NodeId)
            {
                load.Error = $"Adreste başka bir düğüm cevap verdi ({answer.NodeId}).";
                return load;
            }
            load.Observed = true;
            load.Samples.AddRange(answer.Samples);
        }
        catch (RpcException ex) when (!ct.IsCancellationRequested)
        {
            load.Error = ex.StatusCode == StatusCode.Unimplemented ? "Düğüm yük sorgusunu bilmiyor (eski sürüm)." : $"{ex.StatusCode}: {ex.Status.Detail}";
        }
        catch (Exception ex) when (!ct.IsCancellationRequested && ex is not OutOfMemoryException)
        {
            load.Error = ex.Message;
        }
        return load;
    }

    /// <summary>Bir yük örneği, yönetim servisi biçiminde.</summary>
    public static LoadSample ToWire(NodeLoadSample s)
    {
        ArgumentNullException.ThrowIfNull(s);
        var wire = new LoadSample
        {
            Time = Timestamp.FromDateTimeOffset(s.Time),
            Interval = Duration.FromTimeSpan(s.Interval),
            CpuPercent = s.CpuPercent,
            WorkingSetMb = s.WorkingSetMb,
            AllocatedMbPerSecond = s.AllocatedMbPerSecond,
            GcPausePercent = s.GcPausePercent,
            Gen2Collections = s.Gen2Collections,
            ThreadPoolDelayMs = s.ThreadPoolDelayMs,
            ThreadPoolQueue = s.ThreadPoolQueue,
            ThreadPoolThreads = s.ThreadPoolThreads,
            LockContentionsPerSecond = s.LockContentionsPerSecond,
            RpcPerSecond = s.RpcPerSecond,
            RpcErrors = s.RpcErrors,
            RpcResourceExhausted = s.RpcResourceExhausted,
            StorePerSecond = s.StorePerSecond,
            StoreErrors = s.StoreErrors,
            TaskErrors = s.TaskErrors,
            ParkedTasks = s.ParkedTasks,
        };
        if (s.RpcP95Ms is { } rpc)
        {
            wire.RpcP95Ms = rpc;
        }
        if (s.StoreP95Ms is { } store)
        {
            wire.StoreP95Ms = store;
        }
        if (s.ScheduleToStartP95Ms is { } sts)
        {
            wire.ScheduleToStartP95Ms = sts;
        }
        if (s.DbConnectionsUsed is { } used)
        {
            wire.DbConnectionsUsed = used;
        }
        if (s.DbConnectionsMax is { } max)
        {
            wire.DbConnectionsMax = max;
        }
        if (s.DbPendingRequests is { } pending)
        {
            wire.DbPendingRequests = pending;
        }
        if (s.DbTimeouts is { } timeouts)
        {
            wire.DbTimeouts = timeouts;
        }
        if (s.HttpConnections is { } connections)
        {
            wire.HttpConnections = connections;
        }
        if (s.HttpQueuedRequests is { } queuedRequests)
        {
            wire.HttpQueuedRequests = queuedRequests;
        }
        if (s.HttpQueuedConnections is { } queuedConnections)
        {
            wire.HttpQueuedConnections = queuedConnections;
        }
        return wire;
    }
}
