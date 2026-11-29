using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Seyir.Core.Ports;
using Seyir.Features.Node;
using Seyir.Persistence;
using Seyir.Persistence.Sqlite;
using Temporalio.Client;

namespace Seyir.Sdk.Tests;

/// <summary>
/// Kademeli yükseltme: eski sürüm bir düğüm canlıyken, kalıcı verisini onun yanlış okuyacağı özellikler kapalıdır;
/// düğüm ayrılınca contract adımı kendiliğinden uygulanır ve özellikler açılır. Daha yeni bir biçim gören düğüm kapanır.
/// </summary>
public sealed class ClusterFormatTests
{
    private static readonly Guid OldSession = Guid.NewGuid();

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

        var withContracts = new ClusterFormat([2, 5]);
        withContracts.Observe(6); // 6 bir expand adımı
        Assert.Equal(5, withContracts.Level);
        Assert.Equal(6, withContracts.AppliedVersion);
    }

    /// <summary>Faz 2 düğümünün bıraktığı veritabanı: şema 4'te ve canlı (uzun ömürlü) üyelik kaydı.</summary>
    private static async Task<string> DatabaseWithOldNodeAsync()
    {
        string db = TestServer.NewDatabasePath();
        await using (var sqlite = new SqliteDatabase($"Data Source={db}"))
        {
            await using (var conn = await sqlite.OpenAsync(Ct))
            await using (var session = new SqliteSchemaSession(conn))
            {
                await new MigrationRunner(SqliteSchema.Steps, TimeProvider.System).MigrateAsync(session, 4, contractGateOpen: false, Ct);
            }
            Assert.True(await new SqliteMembershipStore(sqlite).HeartbeatAsync(
                new MemberHeartbeat("old-node", "localhost:1", OldSession, DateTime.UtcNow.Ticks, 4, TimeSpan.FromMinutes(10)), Ct));
        }
        Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools();
        return db;
    }

    private static async Task<Temporalio.Exceptions.RpcException.StatusCode> CodeOfAsync(Func<Task> call)
    {
        var error = await Assert.ThrowsAsync<Temporalio.Exceptions.RpcException>(call);
        return error.Code;
    }

    [Fact]
    public async Task Features_that_need_every_node_wait_until_the_old_node_leaves()
    {
        string db = await DatabaseWithOldNodeAsync();
        await using var server = await TestServer.StartAsync(db, TestServer.FreePort(), deleteOnDispose: true,
            "--Seyir:Migration:WatchInterval=00:00:00.300");
        var format = server.Services.GetRequiredService<ClusterFormat>();
        Assert.Equal(4, format.AppliedVersion); // contract adımı eski düğümü bekliyor
        var client = await server.ConnectAsync();
        var delayed = new WorkflowOptions($"format-{Guid.NewGuid():N}", "sdk-sample") { StartDelay = TimeSpan.FromMinutes(1) };
        const Temporalio.Exceptions.RpcException.StatusCode refused = Temporalio.Exceptions.RpcException.StatusCode.FailedPrecondition;

        Assert.Equal(refused, await CodeOfAsync(() => client.StartWorkflowAsync((TimerWorkflow wf) => wf.RunAsync(), delayed)));
        var cron = new WorkflowOptions($"cron-{Guid.NewGuid():N}", "sdk-sample") { CronSchedule = "@hourly" };
        Assert.Equal(refused, await CodeOfAsync(() => client.StartWorkflowAsync((TimerWorkflow wf) => wf.RunAsync(), cron)));

        // Eski düğüm ayrıldı: biçim yeniden başlatma olmadan (birkaç temiz turdan sonra) yükselir.
        var members = server.Services.GetRequiredService<IMembershipStore>();
        await members.LeaveAsync("old-node", OldSession, Ct);
        var deadline = DateTime.UtcNow.AddSeconds(30);
        while (true)
        {
            try
            {
                await client.StartWorkflowAsync((TimerWorkflow wf) => wf.RunAsync(), delayed);
                break;
            }
            catch (Temporalio.Exceptions.RpcException e) when (e.Code is refused or Temporalio.Exceptions.RpcException.StatusCode.Unavailable
                && DateTime.UtcNow < deadline)
            {
                await Task.Delay(200, Ct); // biçim henüz yükselmedi ya da cell'ler yeniden dağıtılıyor
            }
        }
        Assert.Equal(ClusterFormat.Faz4, format.Level); // sonraki contract adımları da (Faz 4) eski düğüm gidince uygulanır
    }

    [Fact]
    public async Task Node_stops_when_the_cluster_moves_to_a_format_it_does_not_know()
    {
        string db = TestServer.NewDatabasePath();
        await using var server = await TestServer.StartAsync(db, TestServer.FreePort(), deleteOnDispose: true,
            "--Seyir:Migration:WatchInterval=00:00:00.300");
        var stopping = server.Services.GetRequiredService<IHostApplicationLifetime>().ApplicationStopping;
        Assert.False(stopping.IsCancellationRequested);

        // Daha yeni bir sürüm bilinmeyen bir contract adımı uyguladı.
        await using (var sqlite = new SqliteDatabase($"Data Source={db}"))
        await using (var conn = await sqlite.OpenAsync(Ct))
        {
            await using var insert = conn.CreateCommand();
            insert.CommandText = "INSERT INTO schema_history (version, name, checksum, phase, applied_at, duration_ms) " +
                "VALUES (99, 'contract_future', 'x', 2, datetime('now'), 0);";
            await insert.ExecuteNonQueryAsync(Ct);
        }

        await Task.Delay(TimeSpan.FromSeconds(10), stopping).ContinueWith(_ => { }, TaskScheduler.Default);
        Assert.True(stopping.IsCancellationRequested);
        Environment.ExitCode = 0; // kapanışın hata kodu test sürecine geçmesin
    }
}
