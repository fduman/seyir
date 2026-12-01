using Grpc.Net.Client;
using Microsoft.Extensions.DependencyInjection;
using Seyir.Core.Ports;
using Seyir.Protocol.Admin;

namespace Seyir.Sdk.Tests;

/// <summary>Yönetim servisi sorunlu üyelerle: ulaşılamayan adres, adreste başka süreç; görüntü yine döner.</summary>
public sealed class AdminServiceTests
{
    [Fact]
    public async Task Unreachable_members_and_other_processes_are_reported_without_failing_the_call()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = GrpcChannel.ForAddress($"http://localhost:{server.Port}");
        var admin = new AdminService.AdminServiceClient(channel);
        var members = server.Services.GetRequiredService<IMembershipStore>();
        await Within(async () =>
        {
            while ((await members.ListLiveAsync(Ct)).Count != 1)
            {
                await Task.Delay(50, Ct);
            }
            var self = (await members.ListLiveAsync(Ct))[0];
            // Kapanmış bir düğümün süresi dolmamış kaydı ve aynı adresi kullanan başka bir kayıt.
            var ttl = TimeSpan.FromMinutes(5);
            long ticks = DateTime.UtcNow.Ticks;
            Assert.True(await members.HeartbeatAsync(new MemberHeartbeat("ghost", $"localhost:{TestServer.FreePort()}", Guid.NewGuid(), ticks, 1, ttl), Ct));
            Assert.True(await members.HeartbeatAsync(new MemberHeartbeat("impostor", self.Address, Guid.NewGuid(), ticks, 1, ttl), Ct));

            DescribeClusterResponse cluster;
            while (true)
            {
                cluster = await admin.DescribeClusterAsync(new DescribeClusterRequest(), cancellationToken: Ct);
                if (cluster.Members.Count == 3 && cluster.Cells.Any(c => c.RingOwner == "ghost"))
                {
                    break;
                }
                await Task.Delay(ClusterDescriberCache, Ct);
            }
            var byId = cluster.Members.ToDictionary(m => m.NodeId);
            Assert.Equal(Reachability.Reachable, byId[self.NodeId].Reachability);
            Assert.Equal(Reachability.Unreachable, byId["ghost"].Reachability);
            Assert.Equal(Reachability.OtherProcess, byId["impostor"].Reachability);
            Assert.Empty(byId["ghost"].HostedCells);
            Assert.All(cluster.Cells.Where(c => c.RingOwner is "ghost" or "impostor"), c => Assert.False(c.OwnerKnown));
            Assert.All(cluster.Cells.Where(c => c.RingOwner == self.NodeId), c => Assert.True(c.OwnerKnown));
            // Başka sürecin cell'leri "impostor" kaydına yazılmadı.
            Assert.Empty(byId["impostor"].HostedCells);
        });
    }

    private static readonly TimeSpan ClusterDescriberCache = Seyir.Features.WorkflowApi.ClusterDescriber.CacheFor + TimeSpan.FromMilliseconds(100);
}
