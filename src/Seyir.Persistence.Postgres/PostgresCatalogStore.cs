using Npgsql;
using NpgsqlTypes;
using Seyir.Core;
using Seyir.Core.Ports;

namespace Seyir.Persistence.Postgres;

/// <summary>
/// ICatalogStore'un PostgreSQL uygulaması (Temporal: PostgreSQL visibility store). Sıralama Temporal SQL'inki:
/// kapanış zamanı azalan (çalışanlar önde), başlangıç azalan; eşitlikte run kimliği azalan (sayfa sınırı tek satır
/// değeri karşılaştırmasıyla indeksten aransın).
/// </summary>
public sealed class PostgresCatalogStore(NpgsqlDataSource db) : ICatalogStore
{
    private const string CloseKey = "COALESCE(close_time, 'infinity'::timestamptz)";

    /// <summary>İmlecin kapanış anahtarı: çalışan run'ın imleci kapanışsızdır (sonsuz).</summary>
    private const string CursorKey = "COALESCE($3, 'infinity'::timestamptz)";

    public async ValueTask UpsertAsync(CatalogEntry entry, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(entry);
        var e = entry;
        await using var upsert = db.CreateCommand(
            "INSERT INTO executions_visibility (realm_id, run_id, version, workflow_id, workflow_type_name, task_queue, status, " +
            "start_time, execution_time, close_time, history_length, history_size_bytes, execution_duration, parent_workflow_id, " +
            "parent_run_id, root_workflow_id, root_run_id, search_attributes, info, info_codec, info_ver) " +
            "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21) " +
            "ON CONFLICT (realm_id, run_id) DO UPDATE SET version = excluded.version, workflow_id = excluded.workflow_id, " +
            "workflow_type_name = excluded.workflow_type_name, task_queue = excluded.task_queue, status = excluded.status, " +
            "start_time = excluded.start_time, execution_time = excluded.execution_time, close_time = excluded.close_time, " +
            "history_length = excluded.history_length, history_size_bytes = excluded.history_size_bytes, " +
            "execution_duration = excluded.execution_duration, parent_workflow_id = excluded.parent_workflow_id, " +
            "parent_run_id = excluded.parent_run_id, root_workflow_id = excluded.root_workflow_id, root_run_id = excluded.root_run_id, " +
            "search_attributes = excluded.search_attributes, info = excluded.info, info_codec = excluded.info_codec, info_ver = excluded.info_ver " +
            "WHERE excluded.version >= executions_visibility.version");
        var p = upsert.Parameters;
        p.Add(new NpgsqlParameter<Guid> { TypedValue = e.Realm.Value });
        p.Add(new NpgsqlParameter<Guid> { TypedValue = e.RunId });
        p.Add(new NpgsqlParameter<long> { TypedValue = e.Version });
        p.Add(new NpgsqlParameter<string> { TypedValue = e.FlowId });
        p.Add(new NpgsqlParameter<string> { TypedValue = e.WorkflowType });
        p.Add(new NpgsqlParameter<string> { TypedValue = e.TaskQueue });
        p.Add(new NpgsqlParameter<short> { TypedValue = (short)e.Status });
        p.Add(new NpgsqlParameter<DateTimeOffset> { TypedValue = e.StartTime.ToUniversalTime() });
        p.Add(new NpgsqlParameter<DateTimeOffset> { TypedValue = e.ExecutionTime.ToUniversalTime() });
        p.Add(Nullable(e.CloseTime?.ToUniversalTime(), NpgsqlDbType.TimestampTz));
        p.Add(Nullable(e.HistoryLength, NpgsqlDbType.Bigint));
        p.Add(Nullable(e.HistorySizeBytes, NpgsqlDbType.Bigint));
        p.Add(Nullable(e.ExecutionDurationNanos, NpgsqlDbType.Bigint));
        p.Add(Nullable(e.ParentFlowId, NpgsqlDbType.Text));
        p.Add(Nullable(e.ParentRunId, NpgsqlDbType.Text));
        p.Add(new NpgsqlParameter<string> { TypedValue = e.RootFlowId });
        p.Add(new NpgsqlParameter<string> { TypedValue = e.RootRunId });
        p.Add(Nullable(e.SearchAttributes, NpgsqlDbType.Jsonb));
        PostgresFlowStore.AddBlob(p, e.Info);
        await upsert.ExecuteNonQueryAsync(ct);
    }

    public async ValueTask<CatalogPage> ListAsync(CatalogListRequest request, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentOutOfRangeException.ThrowIfLessThan(request.PageSize, 1);
        // Satır değeri karşılaştırması: indeksin sırasıyla (hepsi azalan) aranır, önceki sayfalar taranmaz.
        string after = request.After is null ? "" : $" AND ({CloseKey}, start_time, run_id) < ({CursorKey}, $4, $5)";
        await using var select = db.CreateCommand();
        select.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = request.Realm.Value });
        select.Parameters.Add(new NpgsqlParameter<int> { TypedValue = request.PageSize + 1 }); // bir fazlası: sonraki sayfa var mı
        if (request.After is { } cursor)
        {
            select.Parameters.Add(Nullable(cursor.CloseTime?.ToUniversalTime(), NpgsqlDbType.TimestampTz));
            select.Parameters.Add(new NpgsqlParameter<DateTimeOffset> { TypedValue = cursor.StartTime.ToUniversalTime() });
            select.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = cursor.RunId });
        }
        // Filtre parametreleri sabit parametrelerden sonra numaralanır.
        string where = request.Filter is { } filter ? " AND " + new PostgresCatalogFilter(select.Parameters).Render(filter) : "";
        select.CommandText =
            $"SELECT close_time, start_time, run_id, info, info_codec, info_ver FROM executions_visibility " +
            $"WHERE realm_id = $1{where}{after} ORDER BY {CloseKey} DESC, start_time DESC, run_id DESC LIMIT $2";
        var executions = new List<Blob>();
        CatalogCursor? last = null;
        bool more = false;
        await using var r = await select.ExecuteReaderAsync(ct);
        while (await r.ReadAsync(ct))
        {
            if (executions.Count == request.PageSize)
            {
                more = true;
                break;
            }
            DateTimeOffset? close = r.IsDBNull(0) ? null : r.GetFieldValue<DateTimeOffset>(0);
            last = new CatalogCursor(close, r.GetFieldValue<DateTimeOffset>(1), r.GetGuid(2));
            executions.Add(PostgresFlowStore.ReadBlob(r, 3));
        }
        return new CatalogPage(executions, more ? last : null);
    }

    public async ValueTask<CatalogCount> CountAsync(CatalogCountRequest request, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(request);
        await using var count = db.CreateCommand();
        count.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = request.Realm.Value });
        string where = request.Filter is { } filter ? " AND " + new PostgresCatalogFilter(count.Parameters).Render(filter) : "";
        if (request.GroupBy is not { } group)
        {
            count.CommandText = $"SELECT COUNT(*) FROM executions_visibility WHERE realm_id = $1{where}";
            return new CatalogCount((long)(await count.ExecuteScalarAsync(ct))!, []);
        }
        count.CommandText = $"SELECT {group.Name}, COUNT(*) FROM executions_visibility WHERE realm_id = $1{where} GROUP BY {group.Name} ORDER BY {group.Name}";
        var groups = new List<CatalogGroup>();
        await using var r = await count.ExecuteReaderAsync(ct);
        while (await r.ReadAsync(ct))
        {
            object? value = r.IsDBNull(0) ? null : r.GetValue(0);
            groups.Add(new CatalogGroup(value is short s ? (long)s : value, r.GetInt64(1)));
        }
        return new CatalogCount(groups.Sum(g => g.Count), groups);
    }

    public async ValueTask<bool> IsBackfilledAsync(CellId cell, CancellationToken ct)
    {
        await using var select = db.CreateCommand("SELECT 1 FROM catalog_backfill WHERE cell_no = $1");
        select.Parameters.Add(new NpgsqlParameter<int> { TypedValue = cell.Value });
        return await select.ExecuteScalarAsync(ct) is not null;
    }

    public async ValueTask MarkBackfilledAsync(CellId cell, CancellationToken ct)
    {
        await using var insert = db.CreateCommand("INSERT INTO catalog_backfill (cell_no, done_at) VALUES ($1, now()) ON CONFLICT (cell_no) DO NOTHING");
        insert.Parameters.Add(new NpgsqlParameter<int> { TypedValue = cell.Value });
        await insert.ExecuteNonQueryAsync(ct);
    }

    public async ValueTask<IReadOnlyList<SearchAttributeAlias>> ListSearchAttributesAsync(RealmId realm, CancellationToken ct)
    {
        await using var select = db.CreateCommand("SELECT name, column_name, value_type FROM search_attributes WHERE realm_id = $1 ORDER BY name");
        select.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = realm.Value });
        var aliases = new List<SearchAttributeAlias>();
        await using var reader = await select.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            aliases.Add(new SearchAttributeAlias(reader.GetString(0), reader.GetString(1), (CatalogValueType)reader.GetInt16(2)));
        }
        return aliases;
    }

    public async ValueTask<bool> AddSearchAttributesAsync(RealmId realm, IReadOnlyList<SearchAttributeAlias> aliases, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(aliases);
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        foreach (var alias in aliases)
        {
            // Hedefsiz DO NOTHING: ad ya da sütun çakışması (eşzamanlı kayıt) satırı eklemez, hepsi geri alınır.
            await using var insert = new NpgsqlCommand(
                "INSERT INTO search_attributes (realm_id, name, column_name, value_type) VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING", conn, tx);
            insert.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = realm.Value });
            insert.Parameters.Add(new NpgsqlParameter<string> { TypedValue = alias.Name });
            insert.Parameters.Add(new NpgsqlParameter<string> { TypedValue = alias.Column });
            insert.Parameters.Add(new NpgsqlParameter<short> { TypedValue = (short)alias.Type });
            if (await insert.ExecuteNonQueryAsync(ct) == 0)
            {
                await tx.RollbackAsync(ct);
                return false;
            }
        }
        await tx.CommitAsync(ct);
        return true;
    }

    public async ValueTask RemoveSearchAttributesAsync(RealmId realm, IReadOnlyCollection<string> names, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(names);
        await using var delete = db.CreateCommand("DELETE FROM search_attributes WHERE realm_id = $1 AND name = ANY($2)");
        delete.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = realm.Value });
        delete.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = [.. names] });
        await delete.ExecuteNonQueryAsync(ct);
    }

    private static NpgsqlParameter Nullable(object? value, NpgsqlDbType type) =>
        new() { NpgsqlDbType = type, Value = value ?? DBNull.Value };
}
