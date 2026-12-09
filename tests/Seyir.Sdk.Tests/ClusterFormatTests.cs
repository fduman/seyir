using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Seyir.Core.Ports;
using Seyir.Features.Node;
using Seyir.Persistence;
using Seyir.Persistence.Sqlite;
using Temporalio.Client;

namespace Seyir.Sdk.Tests;

/// <summary>
/// Kademeli yükseltme: eski sürüm bir düğüm canlıyken contract adımları bekler; düğüm ayrılınca kendiliğinden uygulanır.
/// Daha yeni bir biçim gören düğüm kapanır.
/// </summary>
public sealed class ClusterFormatTests
{
    private static readonly Guid OldSession = Guid.NewGuid();

    [Fact]
    public void Format_only_rises()
    {
        var format = new ClusterFormat();
        format.Observe(4);
        Assert.False(format.Supports(5));
        format.Observe(5);
        format.Observe(3);
        Assert.Equal(5, format.AppliedVersion);
        Assert.True(format.Supports(5));

        var withContracts = new ClusterFormat([2, 5]);
        withContracts.Observe(6); // 6 bir expand adımı
        Assert.Equal(5, withContracts.Level);
        Assert.Equal(6, withContracts.AppliedVersion);
    }

    /// <summary>Eski sürümün bildiği şema: deponun bütün adımları.</summary>
    private static readonly int OldSchema = SqliteSchema.Steps[^1].Version;

    /// <summary>
    /// Yeni sürümün adımları: deponunkiler, eski düğümler ayrılınca uygulanacak bir contract adımı ve onu bekleyen bir
    /// expand adımı.
    /// </summary>
    private static readonly IReadOnlyList<ISchemaStep> NewSteps =
    [
        .. SqliteSchema.Steps,
        SqlStep.Create(OldSchema + 1, "contract_format_test", "CREATE TABLE IF NOT EXISTS format_test (x INTEGER);"),
        SqlStep.Create(OldSchema + 2, "after_contract_test", "CREATE TABLE IF NOT EXISTS after_contract_test (x INTEGER);"),
    ];

    /// <summary>Eski sürüm düğümün bıraktığı veritabanı: <see cref="OldSchema"/>'da ve canlı (uzun ömürlü) üyelik kaydı.</summary>
    private static async Task<string> DatabaseWithOldNodeAsync()
    {
        string db = TestServer.NewDatabasePath();
        await using (var sqlite = new SqliteDatabase($"Data Source={db}"))
        {
            await using (var conn = await sqlite.OpenAsync(Ct))
            await using (var session = new SqliteSchemaSession(conn))
            {
                await new MigrationRunner(SqliteSchema.Steps, TimeProvider.System).MigrateAsync(session, OldSchema, contractGateOpen: true, Ct); // eski sürüm kendi contract adımlarını (ör. batch biçimi) uygulamıştı
            }
            Assert.True(await new SqliteMembershipStore(sqlite).HeartbeatAsync(
                new MemberHeartbeat("old-node", "localhost:1", OldSession, DateTime.UtcNow.Ticks, OldSchema, TimeSpan.FromMinutes(10)), Ct));
        }
        Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools();
        return db;
    }

    [Fact]
    public async Task Contract_steps_wait_until_the_old_node_leaves()
    {
        string db = await DatabaseWithOldNodeAsync();
        await using var server = await TestServer.StartAsync(db, TestServer.FreePort(), deleteOnDispose: true, NewSteps,
            "--Seyir:Migration:WatchInterval=00:00:00.300");
        var format = server.Services.GetRequiredService<ClusterFormat>();
        Assert.Equal(OldSchema, format.AppliedVersion); // contract adımı eski düğümü bekliyor; sonraki expand adımı da
        Assert.False(format.Supports(OldSchema + 1));

        // Eski düğüm ayrıldı: bekleyen adımlar yeniden başlatma olmadan (birkaç temiz turdan sonra) uygulanır.
        var members = server.Services.GetRequiredService<IMembershipStore>();
        await members.LeaveAsync("old-node", OldSession, Ct);
        int latest = NewSteps[^1].Version;
        var deadline = DateTime.UtcNow.AddSeconds(30);
        while (format.AppliedVersion < latest)
        {
            Assert.True(DateTime.UtcNow < deadline, $"schema stayed at {format.AppliedVersion}");
            await Task.Delay(200, Ct);
        }

        Assert.True(format.Supports(OldSchema + 1)); // contract adımıyla gelen özellik artık açık
        // Düğüm normal çalışır.
        var client = await server.ConnectAsync();
        while (true)
        {
            try
            {
                await client.StartWorkflowAsync((TimerWorkflow wf) => wf.RunAsync(),
                    new WorkflowOptions($"format-{Guid.NewGuid():N}", "sdk-sample") { StartDelay = TimeSpan.FromMinutes(1) });
                break;
            }
            catch (Temporalio.Exceptions.RpcException e) when (e.Code == Temporalio.Exceptions.RpcException.StatusCode.Unavailable
                && DateTime.UtcNow < deadline)
            {
                await Task.Delay(200, Ct); // cell'ler yeniden dağıtılıyor
            }
        }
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
