using Microsoft.Extensions.DependencyInjection;
using Seyir.Core.Ports;
using Seyir.Features.Node;
using Seyir.Persistence;
using Seyir.Persistence.Sqlite;
using Temporalio.Client;

namespace Seyir.Sdk.Tests;

/// <summary>
/// Kademeli yükseltme: eski sürüm bir düğüm canlıyken, kalıcı verisini onun yanlış okuyacağı özellikler kapalıdır;
/// düğüm ayrılınca contract adımı kendiliğinden uygulanır ve özellikler açılır.
/// </summary>
public sealed class ClusterFormatTests
{
    [Fact]
    public void Format_only_rises()
    {
        var format = new ClusterFormat();
        format.Observe(4);
        Assert.False(format.Supports(ClusterFormat.Faz3));
        format.Observe(5);
        format.Observe(3);
        Assert.Equal(5, format.AppliedVersion);
        Assert.True(format.Supports(ClusterFormat.Faz3));
    }

    [Fact]
    public async Task Features_that_need_every_node_wait_until_the_old_node_leaves()
    {
        string db = TestServer.NewDatabasePath();
        var sqlite = new SqliteDatabase($"Data Source={db}");
        await using (sqlite)
        {
            // Faz 2 düğümü: şema 4'te ve canlı üyelik kaydı (kısa ömürlü; heartbeat atmayacak).
            await using (var conn = await sqlite.OpenAsync(Ct))
            await using (var session = new SqliteSchemaSession(conn))
            {
                await new MigrationRunner(SqliteSchema.Steps, TimeProvider.System).MigrateAsync(session, 4, contractGateOpen: false, Ct);
            }
            Assert.True(await new SqliteMembershipStore(sqlite).HeartbeatAsync(
                new MemberHeartbeat("old-node", "localhost:1", Guid.NewGuid(), DateTime.UtcNow.Ticks, 4, TimeSpan.FromSeconds(5)), Ct));
        }
        Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools();

        await using var server = await TestServer.StartAsync(db, TestServer.FreePort(), deleteOnDispose: true,
            "--Seyir:Migration:WatchInterval=00:00:01");
        var format = server.Services.GetRequiredService<ClusterFormat>();
        Assert.Equal(4, format.AppliedVersion); // contract adımı eski düğümü bekliyor
        var client = await server.ConnectAsync();
        var options = new WorkflowOptions($"format-{Guid.NewGuid():N}", "sdk-sample") { StartDelay = TimeSpan.FromMinutes(1) };

        var refused = await Assert.ThrowsAsync<Temporalio.Exceptions.RpcException>(() =>
            client.StartWorkflowAsync((TimerWorkflow wf) => wf.RunAsync(), options));
        Assert.Equal(Temporalio.Exceptions.RpcException.StatusCode.FailedPrecondition, refused.Code);

        // Eski düğümün kaydı düştü: biçim yeniden başlatma olmadan yükselir, gecikmeli başlatma kabul edilir.
        var deadline = DateTime.UtcNow.AddSeconds(40);
        while (true)
        {
            try
            {
                await client.StartWorkflowAsync((TimerWorkflow wf) => wf.RunAsync(), options);
                break;
            }
            catch (Temporalio.Exceptions.RpcException) when (DateTime.UtcNow < deadline)
            {
                await Task.Delay(500, Ct); // biçim henüz yükselmedi ya da cell'ler yeniden dağıtılıyor
            }
        }
        Assert.Equal(ClusterFormat.Faz3, format.AppliedVersion);
    }
}
