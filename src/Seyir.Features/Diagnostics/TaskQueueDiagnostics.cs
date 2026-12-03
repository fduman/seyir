using Google.Protobuf.WellKnownTypes;
using Grpc.Core;
using Seyir.Core;
using Seyir.Core.Lanes;
using Seyir.Core.Ports;
using Seyir.Features.Node;
using Seyir.Features.WorkflowApi;
using Seyir.Protocol.Admin;
using Seyir.Protocol.Node;

namespace Seyir.Features.Diagnostics;

/// <summary>
/// Yönetim servisinin task queue teşhisi: task queue'nun workflow ve activity bölümlerinin gözlemi sahibi olan düğümden
/// okunur (bu düğümdeyse doğrudan, değilse iç porttan <c>DescribeLane</c>), kurallar (<see cref="TaskQueueRules"/>) bu
/// düğümde çalışır. Ulaşılamayan bölüm teşhisi başarısız kılmaz, bulgu olur. Gözlem lane'i açmaz: bu düğümde açık
/// değilse yalnızca store'daki backlog sayılır.
/// </summary>
public sealed class TaskQueueDiagnostics(SeyirNode node, PeerClients peers, TimeProvider? time = null)
{
    /// <summary>Bir bölümün sahibine sorulan gözlemin süre sınırı.</summary>
    private static readonly TimeSpan PeerTimeout = TimeSpan.FromSeconds(3);

    private readonly TimeProvider _time = time ?? TimeProvider.System;

    public async Task<DiagnoseTaskQueueResponse> DiagnoseAsync(string ns, string taskQueue, CancellationToken ct)
    {
        if (string.IsNullOrEmpty(taskQueue) || !LanePartitions.IsValidName(taskQueue))
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "A valid task queue name is required."));
        }
        // Yalnızca okur: bilinmeyen namespace kaydedilmez (AutoRegister açık olsa da) ve kayıt tablosu ad başına sınırlı
        // sıklıkla yeniden okunur (kimlik doğrulamasız bir döngü veritabanını istek hızında okutmasın).
        string name = string.IsNullOrEmpty(ns) ? "default" : ns;
        RealmId realm;
        try
        {
            realm = (await node.Namespaces.FindAsync(name, ct)
                ?? throw new RpcException(new Status(StatusCode.NotFound, $"Namespace {name} is not found."))).Id;
        }
        catch (Exception ex) when (ex is not RpcException && NamespaceErrors.ToRpc(ex) is { } rpc)
        {
            throw rpc;
        }
        var response = new DiagnoseTaskQueueResponse { AnsweredBy = node.Options.NodeId, Time = Timestamp.FromDateTimeOffset(_time.GetUtcNow()) };
        foreach (var kind in new[] { TaskKind.Workflow, TaskKind.Activity })
        {
            for (int p = 0; p < LanePartitions.Count; p++)
            {
                response.Parts.Add(await ObserveAsync(realm, taskQueue, kind, p, ct));
            }
        }
        response.Findings.AddRange(TaskQueueRules.Evaluate(response.Parts));
        return response;
    }

    private async Task<LanePart> ObserveAsync(RealmId realm, string taskQueue, TaskKind kind, int partition, CancellationToken ct)
    {
        var part = new LanePart { Kind = kind, Partition = partition };
        var key = LanePartitions.KeyOf(realm, taskQueue, LaneKindOf(kind), partition);
        try
        {
            var route = await node.RouteLaneAsync(key, ct);
            if (route.IsLocal)
            {
                part.Owner = node.Options.Address;
                part.Stats = ToWire(await (await node.LanesAsync(ct)).DescribeAsync(key, ct));
                part.Observed = true;
            }
            else if (route.OwnerAddress is { } owner)
            {
                part.Owner = owner;
                var described = await peers.DescribeLaneAsync(owner, new DescribeLaneRequest
                {
                    RealmId = realm.Value.ToString("N"),
                    TaskQueue = taskQueue,
                    Kind = kind,
                    Partition = partition,
                }, PeerTimeout, ct);
                if (described.Hosted)
                {
                    (part.Stats, part.Observed) = (described.Stats, true);
                }
                else
                {
                    part.Error = "bölüm el değiştiriyor";
                }
            }
            else
            {
                part.Error = "sahibi henüz bilinmiyor";
            }
        }
        catch (Exception ex) when (!ct.IsCancellationRequested && ex is not OutOfMemoryException)
        {
            // Ulaşılamayan sahip, kapanan düğüm (NodeUnavailableException) ya da yerel sayımda veritabanı hatası: bölüm gözlenemedi
            // sayılır, teşhis başarısız olmaz (bölüm uzakta da yerelde de aynı davranış).
            part.Error = ex is RpcException rpc ? $"{rpc.StatusCode}: {rpc.Status.Detail}" : ex.Message;
        }
        return part;
    }

    public static LaneKind LaneKindOf(TaskKind kind) => kind switch
    {
        TaskKind.Workflow => LaneKind.Turn,
        TaskKind.Activity => LaneKind.Step,
        _ => throw new RpcException(new Status(StatusCode.InvalidArgument, $"Unknown task kind {kind}.")),
    };

    /// <summary>Lane gözleminin teşhis biçimi.</summary>
    public static LaneStats ToWire(LaneDescription lane)
    {
        ArgumentNullException.ThrowIfNull(lane);
        var stats = new LaneStats
        {
            BacklogCount = lane.BacklogCount,
            AddRate = lane.AddRate,
            DispatchRate = lane.DispatchRate,
            WaitingPollers = lane.WaitingPollers,
            SinceLastPoll = lane.SinceLastPoll is { } poll ? Duration.FromTimeSpan(poll) : null,
            SinceLastDispatch = lane.SinceLastDispatch is { } dispatch ? Duration.FromTimeSpan(dispatch) : null,
            BusyRate = lane.BusyRate,
            BusyTotal = lane.BusyTotal,
        };
        stats.Pollers.AddRange(lane.Pollers.Select(p => new Seyir.Protocol.Admin.LanePoller { Identity = p.Identity, LastAccess = Timestamp.FromDateTimeOffset(p.LastAccess) }));
        return stats;
    }
}
