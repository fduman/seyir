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
        // TODO Faz 2: kapı küme çapında olmalı (üyelik tablosundaki en düşük düğüm sürümü); şimdilik operatör ayarı.
        // GetValue<T> trim uyarısı (IL2026) verdiği için elle ayrıştırılıyor.
        bool contractGateOpen = bool.TryParse(config["Seyir:Migration:ContractGateOpen"], out bool gate) && gate;
        if (store == "sqlite")
        {
            var db = app.Services.GetRequiredService<SqliteDatabase>();
            await using var conn = await db.OpenAsync(CancellationToken.None);
            await using var session = new SqliteSchemaSession(conn);
            var runner = new MigrationRunner(SqliteSchema.Steps, TimeProvider.System);
            await runner.MigrateAsync(session, runner.LatestVersion, contractGateOpen, CancellationToken.None);
        }
        else
        {
            var db = app.Services.GetRequiredService<NpgsqlDataSource>();
            await using var conn = await db.OpenConnectionAsync();
            await using var session = new PostgresSchemaSession(conn);
            var runner = new MigrationRunner(PostgresSchema.Steps, TimeProvider.System);
            await runner.MigrateAsync(session, runner.LatestVersion, contractGateOpen, CancellationToken.None);
        }

        // Temporal WorkflowService uyumlu uç noktalar (Faz 1 alt kümesi).
        app.MapGrpcService<WorkflowServiceEndpoint>();
        // Düğümler arası iç servis (lane'e teslim, işi flow sahibinde başlatma).
        app.MapGrpcService<NodeServiceEndpoint>();
        return app;
    }
}
