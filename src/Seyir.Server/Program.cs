using Npgsql;
using OpenTelemetry.Metrics;
using OpenTelemetry.Trace;
using Seyir.Core.Ports;
using Seyir.Observability;
using Seyir.Persistence;
using Seyir.Persistence.Postgres;
using Seyir.Persistence.Sqlite;

// Composition root: adapter seçimi, açılışta migration, gRPC ve OTel burada birleşir.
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
        break;
    case "postgres":
        builder.Services.AddSingleton(_ => NpgsqlDataSource.Create(
            config["Seyir:Postgres:ConnectionString"] ?? throw new InvalidOperationException("Seyir:Postgres:ConnectionString is required.")));
        builder.Services.AddSingleton<ICellLeaseStore, PostgresCellLeaseStore>();
        builder.Services.AddSingleton<IFlowStore, PostgresFlowStore>();
        builder.Services.AddSingleton<IJournalStore, PostgresJournalStore>();
        builder.Services.AddSingleton<ICellQueueStore, PostgresCellQueueStore>();
        break;
    default:
        throw new NotSupportedException($"Unknown store '{store}'. Supported: sqlite, postgres.");
}

builder.Services.AddSingleton(TimeProvider.System);
builder.Services.AddSingleton<SeyirMetrics>();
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

// TODO Faz 1: Seyir.Features altındaki Temporal WorkflowService uyumlu uç noktalar:
// app.MapGrpcService<WorkflowServiceEndpoint>();
await app.RunAsync();
