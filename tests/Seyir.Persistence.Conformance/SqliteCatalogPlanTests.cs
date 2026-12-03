using Microsoft.Data.Sqlite;
using Seyir.Core;
using Seyir.Core.Ports;
using Seyir.Core.Visibility;
using Seyir.Persistence.Sqlite;

namespace Seyir.Persistence.Conformance;

/// <summary>
/// Görünürlük sorgularının SQLite planları: search attribute ve seyrek sistem sütunlarının indeksleri kısmidir
/// (<c>WHERE sütun IS NOT NULL</c>). SQLite kısmi indeksi, sorguda sütunla <c>IS</c> dışında bir karşılaştırma varsa
/// kullanır; store'un çalıştırdığı SQL'in kendisi üzerinde EXPLAIN QUERY PLAN ile doğrulanır.
/// </summary>
public sealed class SqliteCatalogPlanTests : IAsyncLifetime
{
    private static readonly RealmId Realm = new(Guid.Parse("31313131-5353-7575-9797-191919191919"));
    private static readonly DateTimeOffset Now = new(2026, 12, 3, 12, 0, 0, TimeSpan.Zero);
    private readonly SqliteDatabase _db = new($"Data Source=plan-{Guid.NewGuid():N};Mode=Memory;Cache=Shared");
    private SqliteConnection _keepAlive = null!;

    public async ValueTask InitializeAsync()
    {
        _keepAlive = await _db.OpenAsync(Ct);
        await using (var session = new SqliteSchemaSession(_keepAlive))
        {
            var runner = new MigrationRunner(SqliteSchema.Steps, TimeProvider.System);
            await runner.MigrateAsync(session, runner.LatestVersion, contractGateOpen: true, Ct);
        }
        // 10 000 run; yalnızca %1'inde search attribute ve parent var.
        await using var fill = _keepAlive.CreateCommand();
        fill.CommandText =
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 10000) " +
            "INSERT INTO executions_visibility (realm_id, run_id, version, workflow_id, workflow_type_name, task_queue, status, start_time, " +
            "execution_time, close_time, parent_workflow_id, root_workflow_id, root_run_id, search_attributes, info, info_codec, info_ver) " +
            "SELECT $realm, randomblob(16), 1, 'wf-' || i, 'Flow', 'q', 1, i, i, NULL, " +
            "CASE WHEN i % 100 = 0 THEN 'parent-' || i END, 'wf-' || i, 'r', " +
            "CASE WHEN i % 100 = 0 THEN json_object('Keyword01', 'k' || (i % 5), 'Int01', i, 'Bool01', json('true')) END, " +
            "x'01', 1, 1 FROM n; ANALYZE;";
        fill.Parameters.AddWithValue("$realm", Realm.Value.ToByteArray());
        await fill.ExecuteNonQueryAsync(Ct);
    }

    public async ValueTask DisposeAsync()
    {
        await _keepAlive.DisposeAsync();
        await _db.DisposeAsync();
    }

    [Theory]
    [InlineData("Keyword01 = 'k1'", "vis_by_keyword01")]
    [InlineData("Keyword01 IN ('k1', 'k2')", "vis_by_keyword01")]
    [InlineData("Keyword01 STARTS_WITH 'k'", "vis_by_keyword01")]
    [InlineData("Int01 > 10", "vis_by_int01")]
    [InlineData("Int01 BETWEEN 100 AND 300", "vis_by_int01")]
    [InlineData("Bool01 = true", "vis_by_bool01")]
    [InlineData("ParentWorkflowId = 'parent-100'", "vis_by_parent_workflow_id")]
    public async Task Search_attribute_filters_use_the_partial_indexes(string query, string index)
    {
        var filter = VisibilityQueries.Parse(query, null, Now).Filter;
        Assert.Contains(index, await PlanAsync(c => SqliteCatalogStore.PrepareList(c, new CatalogListRequest(Realm, 100, null, filter))), StringComparison.Ordinal);
        Assert.Contains(index, await PlanAsync(c => SqliteCatalogStore.PrepareCount(c, new CatalogCountRequest(Realm, filter))), StringComparison.Ordinal);
    }

    [Fact]
    public async Task Is_null_cannot_use_a_partial_index()
    {
        var filter = VisibilityQueries.Parse("Keyword01 IS NULL", null, Now).Filter;
        Assert.DoesNotContain("vis_by_keyword01", await PlanAsync(c => SqliteCatalogStore.PrepareCount(c, new CatalogCountRequest(Realm, filter))),
            StringComparison.Ordinal);
    }

    private async Task<string> PlanAsync(Action<SqliteCommand> prepare)
    {
        await using var conn = await _db.OpenAsync(Ct);
        await using var explain = conn.CreateCommand();
        prepare(explain);
        explain.CommandText = "EXPLAIN QUERY PLAN " + explain.CommandText;
        var lines = new List<string>();
        await using var r = await explain.ExecuteReaderAsync(Ct);
        while (await r.ReadAsync(Ct))
        {
            lines.Add(r.GetString(3));
        }
        return string.Join('\n', lines);
    }
}
