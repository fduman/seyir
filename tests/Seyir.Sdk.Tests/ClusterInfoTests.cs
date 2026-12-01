extern alias protocol;
using Grpc.Net.Client;
using protocol::Temporalio.Api.WorkflowService.V1;
using WorkflowServiceClient = protocol::Temporalio.Api.WorkflowService.V1.WorkflowService.WorkflowServiceClient;

namespace Seyir.Sdk.Tests;

/// <summary>GetClusterInfo: Temporal arayüzü ve CLI'ın okuduğu küme bilgisi.</summary>
public sealed class ClusterInfoTests
{
    [Fact]
    public async Task Cluster_info_reports_the_cluster_and_keeps_its_id_across_restarts()
    {
        string db = TestServer.NewDatabasePath();
        string clusterId;
        await using (var first = await TestServer.StartAsync(db, TestServer.FreePort(), deleteOnDispose: false,
            "--Seyir:ClusterName=deneme", "--Seyir:CellCount=4"))
        {
            var info = await InfoAsync(first);
            Assert.Equal("deneme", info.ClusterName);
            Assert.Equal(4, info.HistoryShardCount);
            Assert.Equal("sqlite", info.PersistenceStore);
            Assert.Equal("sqlite", info.VisibilityStore);
            Assert.StartsWith("1.", info.ServerVersion, StringComparison.Ordinal);
            Assert.Equal(info.ServerVersion, info.VersionInfo.Current.Version);
            Assert.Equal(1, info.InitialFailoverVersion);
            Assert.True(Guid.TryParse(info.ClusterId, out _));
            clusterId = info.ClusterId;
        }
        await using var second = await TestServer.StartAsync(db, TestServer.FreePort(), deleteOnDispose: true);
        var again = await InfoAsync(second);
        Assert.Equal(clusterId, again.ClusterId);
        Assert.Equal("active", again.ClusterName);
        Assert.Equal(4, again.HistoryShardCount); // cell sayısı kümeye bir kez yazılır
    }

    [Fact]
    public async Task Health_service_reports_the_node_and_rejects_unknown_services()
    {
        await using var server = await TestServer.StartAsync();
        await InfoAsync(server); // düğüm hazır
        using var channel = GrpcChannel.ForAddress($"http://localhost:{server.Port}");
        var health = new Grpc.Health.V1.Health.HealthClient(channel);
        foreach (string service in new[] { "", "temporal.api.workflowservice.v1.WorkflowService" })
        {
            var reply = await health.CheckAsync(new Grpc.Health.V1.HealthCheckRequest { Service = service }, cancellationToken: Ct);
            Assert.Equal(Grpc.Health.V1.HealthCheckResponse.Types.ServingStatus.Serving, reply.Status);
        }
        var unknown = await Assert.ThrowsAsync<Grpc.Core.RpcException>(async () =>
            await health.CheckAsync(new Grpc.Health.V1.HealthCheckRequest { Service = "whatever" }, cancellationToken: Ct));
        Assert.Equal(Grpc.Core.StatusCode.NotFound, unknown.StatusCode);
    }

    private static async Task<GetClusterInfoResponse> InfoAsync(TestServer server)
    {
        using var channel = GrpcChannel.ForAddress($"http://localhost:{server.Port}");
        var workflows = new WorkflowServiceClient(channel);
        var deadline = DateTime.UtcNow.AddSeconds(30);
        while (true)
        {
            try
            {
                return await workflows.GetClusterInfoAsync(new GetClusterInfoRequest(), cancellationToken: Ct);
            }
            catch (Grpc.Core.RpcException ex) when (ex.StatusCode == Grpc.Core.StatusCode.Unavailable && DateTime.UtcNow < deadline)
            {
                await Task.Delay(50, Ct); // düğüm henüz hazır değil
            }
        }
    }
}
