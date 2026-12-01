using Google.Protobuf.WellKnownTypes;
using Grpc.Core;
using Seyir.Core;
using Seyir.Core.Ports;
using Seyir.Features.Node;
using Seyir.Protocol.Admin;

namespace Seyir.Features.WorkflowApi;

/// <summary>
/// Seyir yönetim servisi (Temporal: adminservice DescribeCluster). Yalnızca okur: üyelik kayıtları veritabanından,
/// her düğümün tuttuğu cell'ler o düğüme iç porttan sorularak (<c>DescribeNode</c>), halka bu düğümün görüntüsünden.
/// Ulaşılamayan üye çağrıyı başarısız kılmaz, "ulaşılamadı" olarak döner.
/// </summary>
/// <remarks>SDK portunda kimlik doğrulamasız sunulur (Temporal'ın frontend'deki küme bilgisi gibi); yazma işlemi yoktur.</remarks>
public sealed class AdminServiceEndpoint(SeyirNode node, PeerClients peers, IMembershipStore members, ClusterFormat format)
    : AdminService.AdminServiceBase
{
    /// <summary>Bir üyeye sorulan durumun süre sınırı: duran bir düğüm bütün sayfayı bekletmesin.</summary>
    private static readonly TimeSpan PeerTimeout = TimeSpan.FromSeconds(3);

    public override async Task<DescribeClusterResponse> DescribeCluster(DescribeClusterRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(context);
        var ct = context.CancellationToken;
        var self = node.Snapshot();
        if (!self.Ready)
        {
            throw new RpcException(new Status(StatusCode.Unavailable, "Node is not ready."));
        }
        IReadOnlyList<MemberRecord> records;
        try
        {
            records = await members.ListLiveAsync(ct);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !ct.IsCancellationRequested)
        {
            throw new RpcException(new Status(StatusCode.Unavailable, "Membership could not be read; retry."));
        }

        var asks = records.Select(r => r.NodeId == self.NodeId
            ? Task.FromResult(ToWire(self))
            : AskAsync(r, ct)).ToList();
        var described = await Task.WhenAll(asks);
        var response = new DescribeClusterResponse
        {
            AnsweredBy = self.NodeId,
            CellCount = self.CellCount,
            AppliedSchemaVersion = format.AppliedVersion,
            FormatLevel = format.Level,
        };
        for (int i = 0; i < records.Count; i++)
        {
            var record = records[i];
            var member = described[i];
            member.NodeId = record.NodeId;
            member.Address = record.Address;
            member.SchemaVersion = record.SchemaVersion;
            member.SessionStartTime = Timestamp.FromDateTime(new DateTime(record.SessionStartTicks, DateTimeKind.Utc));
            member.HeartbeatTime = Timestamp.FromDateTimeOffset(record.HeartbeatAt);
            member.ExpireTime = Timestamp.FromDateTimeOffset(record.ExpiresAt);
            response.Members.Add(member);
        }
        if (!records.Any(r => r.NodeId == self.NodeId))
        {
            // Bu düğümün kaydı canlı listede yok (üyelik bayat): yine de kendi durumunu göster.
            var member = ToWire(self);
            member.NodeId = self.NodeId;
            member.Address = node.Options.Address;
            member.SchemaVersion = node.Options.SchemaVersion;
            response.Members.Add(member);
        }

        var hosts = response.Members
            .SelectMany(m => m.HostedCells.Where(c => c.Running).Select(c => (c.Cell, m.NodeId)))
            .ToLookup(x => x.Cell, x => x.NodeId);
        for (int cell = 1; cell <= self.CellCount; cell++)
        {
            var info = new CellInfo { Cell = cell, RingOwner = self.Ring?.OwnerOf(new CellId(cell))?.NodeId ?? "" };
            info.HostedBy.AddRange(hosts[cell].Order(StringComparer.Ordinal));
            response.Cells.Add(info);
        }
        return response;
    }

    /// <summary>Düğümün yönetim görüntüsü, iç servis biçiminde (üyelik alanları çağıran tarafından doldurulur).</summary>
    public static ClusterMember ToWire(NodeSnapshot snapshot)
    {
        ArgumentNullException.ThrowIfNull(snapshot);
        var member = new ClusterMember
        {
            NodeId = snapshot.NodeId,
            Reachable = true,
            Ready = snapshot.Ready,
            Draining = snapshot.Draining,
            MembershipFresh = snapshot.MembershipFresh,
        };
        member.HostedCells.AddRange(snapshot.Cells.Select(c => new HostedCell
        {
            Cell = c.Cell.Value,
            Running = c.Epoch is not null,
            Epoch = c.Epoch?.Value ?? 0,
        }));
        return member;
    }

    private async Task<ClusterMember> AskAsync(MemberRecord record, CancellationToken ct)
    {
        try
        {
            var member = await peers.DescribeNodeAsync(record.Address, PeerTimeout, ct);
            // Adres başka bir düğüme geçmişse (yeniden başlatma, adres çakışması) onun cell'leri bu üyeye yazılmasın.
            return member.NodeId == record.NodeId
                ? member
                : Unreachable($"Address answered as node '{member.NodeId}'.");
        }
        catch (RpcException ex) when (!ct.IsCancellationRequested)
        {
            return Unreachable(ex.StatusCode == StatusCode.Unimplemented
                ? "Node does not support DescribeNode (older version)."
                : $"{ex.StatusCode}: {ex.Status.Detail}");
        }
        catch (Exception ex) when (!ct.IsCancellationRequested && ex is HttpRequestException or ObjectDisposedException or OperationCanceledException)
        {
            return Unreachable(ex.Message);
        }
    }

    private static ClusterMember Unreachable(string error) => new() { Reachable = false, ReachableError = error };
}
