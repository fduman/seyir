extern alias protocol;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Seyir.Core.Ports;
using Seyir.Features.Node;
using Seyir.Persistence;
using Seyir.Persistence.Sqlite;
using Temporalio.Client;
using OperatorServiceClient = protocol::Temporalio.Api.OperatorService.V1.OperatorService.OperatorServiceClient;
using WorkflowServiceClient = protocol::Temporalio.Api.WorkflowService.V1.WorkflowService.WorkflowServiceClient;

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
    /// <param name="schema">Eski sürümün bildiği son adım; verilmezse <see cref="OldSchema"/>.</param>
    private static async Task<string> DatabaseWithOldNodeAsync(int? schema = null)
    {
        string db = TestServer.NewDatabasePath();
        await using (var sqlite = new SqliteDatabase($"Data Source={db}"))
        {
            await using (var conn = await sqlite.OpenAsync(Ct))
            await using (var session = new SqliteSchemaSession(conn))
            {
                await new MigrationRunner(SqliteSchema.Steps, TimeProvider.System).MigrateAsync(session, schema ?? OldSchema, contractGateOpen: true, Ct); // eski sürüm kendi contract adımlarını (ör. batch biçimi) uygulamıştı
            }
            Assert.True(await new SqliteMembershipStore(sqlite).HeartbeatAsync(
                new MemberHeartbeat("old-node", "localhost:1", OldSession, DateTime.UtcNow.Ticks, schema ?? OldSchema, TimeSpan.FromMinutes(10)), Ct));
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

    /// <summary>
    /// Geri çağrıları tanımayan (düzey 7) ya da endpoint tablosunu bekleten (contract adımı 5 uygulanmamış) eski düğüm canlıyken
    /// Nexus kapalıdır; geri çağrılı başlatma geçici hatadır (SDK'ların handler'ı kalıcı saymasın) ve namespace silinebilir.
    /// </summary>
    [Theory]
    [InlineData(7)]
    [InlineData(4)]
    public async Task Nexus_waits_until_every_node_knows_it(int oldSchema)
    {
        string db = await DatabaseWithOldNodeAsync(oldSchema);
        await using var server = await TestServer.StartAsync(db, TestServer.FreePort(), deleteOnDispose: true);
        Assert.Equal(oldSchema, server.Services.GetRequiredService<ClusterFormat>().AppliedVersion);
        using var channel = server.OpenChannel();
        var api = new WorkflowServiceClient(channel);
        var operators = new OperatorServiceClient(channel);
        Assert.False((await api.GetSystemInfoAsync(new(), cancellationToken: Ct)).Capabilities.Nexus);

        var start = new protocol::Temporalio.Api.WorkflowService.V1.StartWorkflowExecutionRequest
        {
            Namespace = "default", WorkflowId = "callback", WorkflowType = new() { Name = "X" }, TaskQueue = new() { Name = "q" }, RequestId = "r",
        };
        start.CompletionCallbacks.Add(new protocol::Temporalio.Api.Common.V1.Callback { Nexus = new() { Url = "temporal://system" } });
        var refused = await Assert.ThrowsAsync<Grpc.Core.RpcException>(async () => await api.StartWorkflowExecutionAsync(start, cancellationToken: Ct));
        Assert.Equal(Grpc.Core.StatusCode.Unavailable, refused.StatusCode);

        var spec = NexusEndpointApiTests.Spec("orders", "default", "q");
        if (oldSchema < 6)
        {
            refused = await Assert.ThrowsAsync<Grpc.Core.RpcException>(async () => await operators.CreateNexusEndpointAsync(new() { Spec = spec }, cancellationToken: Ct));
            Assert.Equal(Grpc.Core.StatusCode.FailedPrecondition, refused.StatusCode);
        }
        else
        {
            await operators.CreateNexusEndpointAsync(new() { Spec = spec }, cancellationToken: Ct);
        }
        await Operator.RegisterNamespaceAsync(await server.ConnectAsync(), "silinecek");
        await operators.DeleteNamespaceAsync(new() { Namespace = "silinecek" }, cancellationToken: Ct);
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
