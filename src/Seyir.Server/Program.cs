using OpenTelemetry.Metrics;
using OpenTelemetry.Trace;
using Seyir.Core.Ports;
using Seyir.Observability;
using Seyir.Persistence;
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
        break;
    case "postgres":
        throw new NotSupportedException("PostgreSQL adapter Faz 1'de gelecek.");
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
if (store == "sqlite")
{
    var db = app.Services.GetRequiredService<SqliteDatabase>();
    await using var conn = await db.OpenAsync(CancellationToken.None);
    await using var session = new SqliteSchemaSession(conn);
    var runner = new MigrationRunner(SqliteSchema.Steps, TimeProvider.System);
    bool contractGateOpen = config.GetValue("Seyir:Migration:ContractGateOpen", false);
    await runner.MigrateAsync(session, runner.LatestVersion, contractGateOpen, CancellationToken.None);
}

// TODO Faz 1: Seyir.Features altındaki Temporal WorkflowService uyumlu uç noktalar:
// app.MapGrpcService<WorkflowServiceEndpoint>();
await app.RunAsync();
