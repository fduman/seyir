using Microsoft.AspNetCore.Server.Kestrel.Core;
using Npgsql;
using OpenTelemetry.Metrics;
using OpenTelemetry.Trace;
using Seyir.Core.Ports;
using Seyir.Features.Node;
using Seyir.Features.WorkflowApi;
using Seyir.Observability;
using Seyir.Persistence;
using Seyir.Persistence.Postgres;
using Seyir.Persistence.Sqlite;

namespace Seyir.Server;

/// <summary>
/// Composition root: adapter seçimi, açılışta migration, düğüm, gRPC ve OTel burada birleşir.
/// Program ve uçtan uca SDK testleri aynı kurulumu kullanır.
/// </summary>
public static class SeyirHost
{
    public static async Task<WebApplication> BuildAsync(string[] args)
    {
        var builder = WebApplication.CreateBuilder(args);
        var config = builder.Configuration;
        string store = config["Seyir:Store"] ?? "sqlite";

        switch (store)
        {
            case "sqlite":
                builder.Services.AddSingleton(_ => new SqliteDatabase(config["Seyir:Sqlite:ConnectionString"] ?? "Data Source=seyir.db"));
                builder.Services.AddSingleton<ICellLeaseStore, SqliteCellLeaseStore>();
                builder.Services.AddSingleton<IFlowStore, SqliteFlowStore>();
                builder.Services.AddSingleton<IJournalStore, SqliteJournalStore>();
                builder.Services.AddSingleton<ICellQueueStore, SqliteCellQueueStore>();
                builder.Services.AddSingleton<ILaneStore, SqliteLaneStore>();
                builder.Services.AddSingleton<IMembershipStore>(sp => new SqliteMembershipStore(sp.GetRequiredService<SqliteDatabase>()));
                builder.Services.AddSingleton<IClusterSettingsStore, SqliteClusterSettingsStore>();
                break;
            case "postgres":
                builder.Services.AddSingleton(_ => NpgsqlDataSource.Create(
                    config["Seyir:Postgres:ConnectionString"] ?? throw new InvalidOperationException("Seyir:Postgres:ConnectionString is required.")));
                builder.Services.AddSingleton<ICellLeaseStore, PostgresCellLeaseStore>();
                builder.Services.AddSingleton<IFlowStore, PostgresFlowStore>();
                builder.Services.AddSingleton<IJournalStore, PostgresJournalStore>();
                builder.Services.AddSingleton<ICellQueueStore, PostgresCellQueueStore>();
                builder.Services.AddSingleton<ILaneStore, PostgresLaneStore>();
                builder.Services.AddSingleton<IMembershipStore, PostgresMembershipStore>();
                builder.Services.AddSingleton<IClusterSettingsStore, PostgresClusterSettingsStore>();
                break;
            default:
                throw new NotSupportedException($"Unknown store '{store}'. Supported: sqlite, postgres.");
        }

        builder.Services.AddSingleton(TimeProvider.System);

        // Temporal SDK'larının varsayılan adresi: 7233, düz metin HTTP/2 (h2c). TLS Faz 2'de.
        int port = int.TryParse(config["Seyir:Port"], System.Globalization.CultureInfo.InvariantCulture, out int p) ? p : 7233;
        builder.WebHost.ConfigureKestrel(k =>
        {
            // Bir worker bütün long poll'larını tek bağlantıdan açar; varsayılan 100 akış sınırı yanıtları poll'ların
            // arkasına düşürürdü.
            k.Limits.Http2.MaxStreamsPerConnection = 10_000;
            if (config["Seyir:Bind"] == "loopback")
            {
                k.ListenLocalhost(port, listen => listen.Protocols = HttpProtocols.Http2);
            }
            else
            {
                k.ListenAnyIP(port, listen => listen.Protocols = HttpProtocols.Http2);
            }
        });

        int schemaVersion = new MigrationRunner(store == "sqlite" ? SqliteSchema.Steps : PostgresSchema.Steps, TimeProvider.System).LatestVersion;
        var nodeOptions = new SeyirNodeOptions { SchemaVersion = schemaVersion };
        nodeOptions = nodeOptions with
        {
            NodeId = config["Seyir:NodeId"] ?? nodeOptions.NodeId,
            // Diğer düğümlerin bu düğüme ulaştığı adres; tek düğümde yerel adres yeter.
            Address = config["Seyir:Address"] ?? $"localhost:{port}",
            CellCount = int.TryParse(config["Seyir:CellCount"], System.Globalization.CultureInfo.InvariantCulture, out int cells) ? cells : nodeOptions.CellCount,
        };
        builder.Services.AddSingleton(nodeOptions);
        builder.Services.AddSingleton<SeyirMetrics>();
        builder.Services.AddSingleton<INodeEvents, LoggingNodeEvents>();
        // Düğüm iç çağrılar için kanal havuzunu kullanır; havuz da düğümün canlı üye listesini (çağrı anında) okur.
        builder.Services.AddSingleton(sp => new PeerClients(nodeOptions.NodeId, () => sp.GetRequiredService<SeyirNode>().LiveAddresses));
        builder.Services.AddSingleton<IPeerNodes>(sp => sp.GetRequiredService<PeerClients>());
        builder.Services.AddSingleton<SeyirNode>();
        builder.Services.AddHostedService(sp => sp.GetRequiredService<SeyirNode>());
        builder.Services.AddGrpc();
        builder.Services.AddOpenTelemetry()
            .WithMetrics(m => m.AddMeter(SeyirMetrics.Name).AddOtlpExporter())
            .WithTracing(t => t.AddSource(SeyirMetrics.Name).AddOtlpExporter());

        var app = builder.Build();

        // Açılışta migration: veritabanı sunucudan yeniyse ya da uygulanmış bir adım değişmişse sunucu başlamaz.
        // Contract adımları küme çapında kapılıdır: diğer canlı düğümlerin bildiği en eski şema sürümüne kadar
        // uygulanır. Operatör kapıyı elle açabilir (ör. eski düğümlerin kapandığından eminse).
        // GetValue<T> trim uyarısı (IL2026) verdiği için elle ayrıştırılıyor.
        bool operatorOpenedGate = bool.TryParse(config["Seyir:Migration:ContractGateOpen"], out bool gate) && gate;
        var members = app.Services.GetRequiredService<IMembershipStore>();
        if (store == "sqlite")
        {
            var db = app.Services.GetRequiredService<SqliteDatabase>();
            await MigrateAsync(new MigrationRunner(SqliteSchema.Steps, TimeProvider.System), async ct =>
            {
                var conn = await db.OpenAsync(ct);
                return (conn, new SqliteSchemaSession(conn));
            }, members, nodeOptions.NodeId, operatorOpenedGate, app.Logger);
        }
        else
        {
            var db = app.Services.GetRequiredService<NpgsqlDataSource>();
            await MigrateAsync(new MigrationRunner(PostgresSchema.Steps, TimeProvider.System), async ct =>
            {
                var conn = await db.OpenConnectionAsync(ct);
                return (conn, new PostgresSchemaSession(conn));
            }, members, nodeOptions.NodeId, operatorOpenedGate, app.Logger);
        }

        // Temporal WorkflowService uyumlu uç noktalar (Faz 1 alt kümesi).
        app.MapGrpcService<WorkflowServiceEndpoint>();
        // Düğümler arası iç servis (lane'e teslim, işi flow sahibinde başlatma).
        app.MapGrpcService<NodeServiceEndpoint>();
        return app;
    }

    /// <summary>
    /// İki geçişli migration: önce kapı kapalıyken (yalnızca ilk contract adımına kadarki expand adımları; üyelik
    /// tablosu da bunların içinde), sonra diğer canlı düğümlerin yayımladığı şema sürümlerinden hesaplanan kapıyla.
    /// Aynı adla kayıtlı eski bir süreç (yeniden başlatma) sayılmaz. Bekleyen contract adımı, eski düğümler
    /// ayrıldıktan sonraki ilk açılışta uygulanır. Kapı geçtikten sonra katılan eski bir düğüm, bilmediği contract
    /// adımını görüp başlamayı reddeder (<see cref="MigrationRunner"/>).
    /// </summary>
    private static async Task MigrateAsync(MigrationRunner runner,
        Func<CancellationToken, Task<(IAsyncDisposable Connection, ISchemaSession Session)>> open,
        IMembershipStore members, string nodeId, bool operatorOpenedGate, ILogger log)
    {
        await RunAsync(MigrationRunner.ContractGateClosed);
        int gate = MigrationRunner.ContractGateOpen;
        if (!operatorOpenedGate)
        {
            try
            {
                var live = await members.ListLiveAsync(CancellationToken.None);
                gate = MigrationRunner.ContractGateFor(live.Where(m => m.NodeId != nodeId).Select(m => m.SchemaVersion));
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                MigrationLog.MembersUnreadable(log, ex); // kapı kapalı kalır: güvenli taraf
                gate = MigrationRunner.ContractGateClosed;
            }
        }
        var plan = await RunAsync(gate);
        if (plan.BlockedBy is { } blocked)
        {
            MigrationLog.ContractStepWaits(log, blocked.Version, blocked.Name, gate);
        }

        async Task<MigrationPlan> RunAsync(int contractGate)
        {
            var (connection, session) = await open(CancellationToken.None);
            await using (connection)
            await using (session)
            {
                return await runner.MigrateAsync(session, runner.LatestVersion, contractGate, CancellationToken.None);
            }
        }
    }
}

internal static partial class MigrationLog
{
    [LoggerMessage(EventId = 1001, Level = LogLevel.Warning,
        Message = "Cluster members could not be read; contract migration steps stay closed until the next start.")]
    public static partial void MembersUnreadable(ILogger logger, Exception error);

    [LoggerMessage(EventId = 1002, Level = LogLevel.Information,
        Message = "Contract migration step {Version} ({Name}) waits: the oldest live node knows schema version {Gate}. It is applied on a start after older nodes leave.")]
    public static partial void ContractStepWaits(ILogger logger, int version, string name, int gate);
}
