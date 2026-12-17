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
public sealed class ClusterDiagnostics(ClusterDescriber describer, PeerClients peers, NodeLoadMonitor monitor, Node.SeyirNode node, TimeProvider? time = null)
    : IDisposable
{
    private static readonly TimeSpan PeerTimeout = TimeSpan.FromSeconds(3);

    /// <summary>Küme görüntüsü bu sürede gelmezse yalnızca bu düğümün görüntüsüyle devam edilir (veritabanı yanıt vermiyor olabilir).</summary>
    public static readonly TimeSpan ViewTimeout = TimeSpan.FromSeconds(4);

    private readonly TimeProvider _time = time ?? TimeProvider.System;

    /// <summary>Aynı anda en çok bu kadar üyeye sorulur.</summary>
    private readonly SemaphoreSlim _peerSlots = new(ClusterDescriber.MaxParallelPeers);

    /// <summary>Analiz; her üyenin bellekteki bütün örnekleriyle (kurallar bütün pencereye bakar, kırpmayı çağıran yapar).</summary>
    public async Task<AnalyzeClusterResponse> AnalyzeAsync(CancellationToken ct)
    {
        DescribeClusterResponse cluster;
        string? viewError = null;
        try
        {
            using var view = CancellationTokenSource.CreateLinkedTokenSource(ct);
            view.CancelAfter(ViewTimeout);
            cluster = await describer.DescribeAsync(view.Token);
        }
        catch (Exception ex) when (!ct.IsCancellationRequested && ex is RpcException or OperationCanceledException)
        {
            // Üyelik veritabanından okunur: veritabanı yanıt vermiyorsa analiz bu düğümün kendi görüntüsü ve yüküyle sürer.
            viewError = ex is RpcException { StatusCode: StatusCode.Unavailable } rpc && rpc.Status.Detail == "Node is not ready."
                ? "düğüm henüz hazır değil"
                : ex is RpcException other ? other.Status.Detail : $"{ViewTimeout.TotalSeconds:0} sn içinde gelmedi";
            cluster = SelfView();
        }
        var loads = await Task.WhenAll(cluster.Members.Select(m => LoadOfAsync(cluster, m, ct)));
        var response = new AnalyzeClusterResponse { AnsweredBy = cluster.AnsweredBy, Time = Timestamp.FromDateTimeOffset(_time.GetUtcNow()), Cluster = cluster };
        if (viewError is not null)
        {
            var finding = new Finding
            {
                Code = "cluster.view_unavailable", Severity = FindingSeverity.Warning, Scope = "Küme", NodeId = "",
                Title = "Küme görüntüsü okunamadı",
                Detail = $"Üyelik kayıtları okunamadı ({viewError}); yalnızca bu düğüm ({cluster.AnsweredBy}) gösteriliyor.",
                Recommendation = "Üyelik veritabanından okunur: veritabanı bulgularına bakın. Diğer düğümlerin durumu bilinmiyor.",
            };
            response.Findings.Add(finding);
        }
        response.Findings.AddRange(ClusterRules.Evaluate(cluster, loads));
        var ordered = response.Findings.OrderByDescending(f => f.Severity).ToList();
        response.Findings.Clear();
        response.Findings.AddRange(ordered);
        response.Nodes.AddRange(loads);
        return response;
    }

    /// <summary>Yalnızca bu düğümün görüntüsü (üyelik okunamadığında); cell'ler ve halka bilinmiyor.</summary>
    private DescribeClusterResponse SelfView()
    {
        var self = node.Snapshot();
        var member = ClusterDescriber.MemberOf(self);
        member.NodeId = self.NodeId;
        member.Address = node.Options.Address;
        member.SchemaVersion = node.Options.SchemaVersion;
        member.Listed = true; // bilinmiyor: üyelik okunamadı (bayat üyelik bulgusu MembershipFresh'ten gelir)
        return new DescribeClusterResponse
        {
            AnsweredBy = self.NodeId, CellCount = self.CellCount, Time = Timestamp.FromDateTimeOffset(_time.GetUtcNow()), Members = { member },
        };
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
        await _peerSlots.WaitAsync(ct);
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
        finally
        {
            _peerSlots.Release();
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
            WriteWaitAvgMs = s.WriteWaitAvgMs,
            SlowWriteWaits = s.SlowWriteWaits,
            WriteWaits = s.WriteWaits,
            FlowCacheHits = s.FlowCacheHits,
            FlowCacheMisses = s.FlowCacheMisses,
            FlowCacheEvictions = s.FlowCacheEvictions,
            FlowCacheByteEvictions = s.FlowCacheByteEvictions,
            QueueBehindMs = s.QueueBehindMs,
            QueueBehindKind = s.QueueBehindKind,
            QueueBehindCell = s.QueueBehindCell,
        };
        if (s.SqliteWritesPerSecond is { } sqliteWrites)
        {
            wire.SqliteWritesPerSecond = sqliteWrites;
        }
        if (s.SqliteWriteWaitAvgMs is { } sqliteWait)
        {
            wire.SqliteWriteWaitAvgMs = sqliteWait;
        }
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
        if (s.WorkflowTaskScheduleToStartP95Ms is { } turnSts)
        {
            wire.WorkflowTaskScheduleToStartP95Ms = turnSts;
        }
        if (s.ActivityScheduleToStartP95Ms is { } activitySts)
        {
            wire.ActivityScheduleToStartP95Ms = activitySts;
        }
        wire.SlowestTaskQueue = s.SlowestTaskQueue;
        wire.SlowestTaskType = s.SlowestTaskType;
        wire.SlowestScheduleToStartMs = s.SlowestScheduleToStartMs;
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

    public void Dispose() => _peerSlots.Dispose();
}
