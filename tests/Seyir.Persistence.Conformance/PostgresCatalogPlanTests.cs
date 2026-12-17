using Npgsql;
using Seyir.Core;
using Seyir.Core.Ports;
using Seyir.Core.Visibility;
using Seyir.Persistence.Postgres;

namespace Seyir.Persistence.Conformance;

/// <summary>
/// Görünürlük sorgularının PostgreSQL planları: search attribute ve seyrek sistem sütunlarının indeksleri kısmidir
/// (<c>WHERE sütun IS NOT NULL</c>). Planlayıcı bir kısmi indeksi ancak sorgunun koşulu sütunun NULL olmadığını
/// gerektiriyorsa kullanabilir; <see cref="PostgresCatalogFilter"/>'ın ürettiği olumlu koşulların (katı operatör +
/// parametre) bunu sağladığını, store'un çalıştırdığı SQL'in kendisi üzerinde EXPLAIN ile doğrular.
/// </summary>
[Collection(PostgresCollection.Name)]
public sealed class PostgresCatalogPlanTests(PostgresFixture fixture) : IAsyncLifetime
{
    private static readonly RealmId Realm = new(Guid.Parse("21212121-4343-6565-8787-090909090909"));
    private static readonly DateTimeOffset Now = new(2026, 12, 3, 12, 0, 0, TimeSpan.Zero);
    private NpgsqlDataSource _db = null!;

    public async ValueTask InitializeAsync()
    {
        _db = await fixture.CreateMigratedDatabaseAsync();
        // 10 000 run; yalnızca %1'inde search attribute ve parent var, yarısı kapanmış (history_length, execution_duration dolu).
        await using var fill = _db.CreateCommand(
            "INSERT INTO executions_visibility (realm_id, run_id, version, workflow_id, workflow_type_name, task_queue, status, start_time, " +
            "execution_time, close_time, history_length, history_size_bytes, execution_duration, parent_workflow_id, parent_run_id, " +
            "root_workflow_id, root_run_id, search_attributes, info, info_codec, info_ver) " +
            "SELECT $1, gen_random_uuid(), 1, 'wf-' || i, 'Flow', 'q', CASE WHEN i % 2 = 0 THEN 2 ELSE 1 END, " +
            "$2::timestamptz - make_interval(secs => i), $2::timestamptz - make_interval(secs => i), " +
            "CASE WHEN i % 2 = 0 THEN $2::timestamptz ELSE NULL END, CASE WHEN i % 2 = 0 THEN 10 ELSE NULL END, NULL, " +
            "CASE WHEN i % 2 = 0 THEN i::bigint * 1000000000 ELSE NULL END, " +
            "CASE WHEN i % 100 = 0 THEN 'parent-' || i ELSE NULL END, NULL, 'wf-' || i, 'r', " +
            "CASE WHEN i % 100 = 0 THEN jsonb_build_object('Keyword01', 'k' || (i % 5), 'Int01', i, 'Bool01', true, 'Double01', i * 1.5, " +
            "'Datetime01', i, 'KeywordList01', jsonb_build_array('a' || (i % 3)), 'Text01', 'hello w' || i, 'BatcherUser', 'u') ELSE NULL END, " +
            "'\\x01'::bytea, 1, 1 FROM generate_series(1, 10000) AS i");
        fill.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = Realm.Value });
        fill.Parameters.Add(new NpgsqlParameter<DateTimeOffset> { TypedValue = Now });
        await fill.ExecuteNonQueryAsync(Ct);
        await using var analyze = _db.CreateCommand("ANALYZE executions_visibility");
        await analyze.ExecuteNonQueryAsync(Ct);
    }

    public async ValueTask DisposeAsync() => await _db.DisposeAsync();

    [Theory]
    [InlineData("Keyword01 = 'k1'", "vis_by_keyword01")]
    [InlineData("Keyword01 IN ('k1', 'k2')", "vis_by_keyword01")]
    [InlineData("Keyword01 STARTS_WITH 'k'", "vis_by_keyword01")]
    [InlineData("Int01 > 10", "vis_by_int01")]
    [InlineData("Int01 BETWEEN 100 AND 300", "vis_by_int01")]
    [InlineData("Bool01 = true", "vis_by_bool01")]
    [InlineData("Double01 >= 3", "vis_by_double01")]
    [InlineData("Datetime01 > '1970-01-01T00:00:00Z'", "vis_by_datetime01")]
    [InlineData("KeywordList01 = 'a1'", "vis_by_keywordlist01")]
    [InlineData("KeywordList01 IN ('a1', 'a2')", "vis_by_keywordlist01")]
    [InlineData("Text01 = 'hello'", "vis_by_text01")]
    [InlineData("BatcherUser = 'u'", "vis_by_batcheruser")]
    [InlineData("ParentWorkflowId = 'parent-100'", "vis_by_parent_workflow_id")]
    [InlineData("ExecutionDuration > '9990s'", "vis_by_execution_duration")]
    public async Task Search_attribute_filters_use_the_partial_indexes(string query, string index)
    {
        var filter = VisibilityQueries.Parse(query, null, Now).Filter;
        string list = await ExplainAsync(c => PostgresCatalogStore.PrepareList(c, new CatalogListRequest(Realm, 100, null, filter)));
        Assert.Contains(index, list, StringComparison.Ordinal);
        string count = await ExplainAsync(c => PostgresCatalogStore.PrepareCount(c, new CatalogCountRequest(Realm, filter)));
        Assert.Contains(index, count, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Is_null_cannot_use_a_partial_index()
    {
        // Değeri olmayan satırlar kısmi indekste yoktur; IS NULL (ve onu kapsayan olumsuz koşullar) başka yoldan taranır.
        var filter = VisibilityQueries.Parse("Keyword01 IS NULL", null, Now).Filter;
        string plan = await ExplainAsync(c => PostgresCatalogStore.PrepareCount(c, new CatalogCountRequest(Realm, filter)));
        Assert.DoesNotContain("vis_by_keyword01", plan, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Rows_without_attributes_are_not_in_the_partial_indexes()
    {
        await using var sizes = _db.CreateCommand(
            "SELECT (SELECT reltuples FROM pg_class WHERE relname = 'vis_by_keyword01'), (SELECT reltuples FROM pg_class WHERE relname = 'vis_by_text01'), " +
            "(SELECT reltuples FROM pg_class WHERE relname = 'vis_by_history_length'), (SELECT count(*) FROM executions_visibility WHERE text01_tsv IS NULL)");
        await using var r = await sizes.ExecuteReaderAsync(Ct);
        Assert.True(await r.ReadAsync(Ct));
        Assert.Equal(100, r.GetFloat(0));
        Assert.Equal(100, r.GetFloat(1));
        Assert.Equal(5000, r.GetFloat(2));
        Assert.Equal(9900, r.GetInt64(3)); // attribute yoksa tsvector NULL
    }

    private async Task<string> ExplainAsync(Action<NpgsqlCommand> prepare)
    {
        await using var conn = await _db.OpenConnectionAsync(Ct);
        // Küçük tabloda sıralı tarama her zaman ucuz görünür; burada yalnızca indeksin kullanılabilir olduğu sınanır.
        await using (var set = new NpgsqlCommand("SET enable_seqscan = off", conn))
        {
            await set.ExecuteNonQueryAsync(Ct);
        }
        await using var explain = new NpgsqlCommand();
        explain.Connection = conn;
        prepare(explain);
        explain.CommandText = "EXPLAIN " + explain.CommandText;
        var lines = new List<string>();
        await using var r = await explain.ExecuteReaderAsync(Ct);
        while (await r.ReadAsync(Ct))
        {
            lines.Add(r.GetString(0));
        }
        return string.Join('\n', lines);
    }
}
