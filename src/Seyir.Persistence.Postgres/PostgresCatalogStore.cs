using Npgsql;
using NpgsqlTypes;
using Seyir.Core;
using Seyir.Core.Ports;
using Seyir.Core.Visibility;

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

    private const string UpsertSql =
        "INSERT INTO executions_visibility (realm_id, run_id, version, workflow_id, workflow_type_name, task_queue, status, " +
        "start_time, execution_time, close_time, history_length, history_size_bytes, execution_duration, parent_workflow_id, " +
        "parent_run_id, root_workflow_id, root_run_id, search_attributes, info, info_codec, info_ver, state_transition_count) " +
        "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22) " +
        "ON CONFLICT (realm_id, run_id) DO UPDATE SET version = excluded.version, workflow_id = excluded.workflow_id, " +
        "workflow_type_name = excluded.workflow_type_name, task_queue = excluded.task_queue, status = excluded.status, " +
        "start_time = excluded.start_time, execution_time = excluded.execution_time, close_time = excluded.close_time, " +
        "history_length = excluded.history_length, history_size_bytes = excluded.history_size_bytes, " +
        "execution_duration = excluded.execution_duration, parent_workflow_id = excluded.parent_workflow_id, " +
        "parent_run_id = excluded.parent_run_id, root_workflow_id = excluded.root_workflow_id, root_run_id = excluded.root_run_id, " +
        "search_attributes = excluded.search_attributes, info = excluded.info, info_codec = excluded.info_codec, info_ver = excluded.info_ver, " +
        "state_transition_count = excluded.state_transition_count " +
        "WHERE excluded.version >= executions_visibility.version";

    public async ValueTask UpsertAsync(CatalogEntry entry, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(entry);
        await using var upsert = db.CreateCommand(UpsertSql);
        AddUpsertParameters(upsert.Parameters, entry);
        await upsert.ExecuteNonQueryAsync(ct);
    }

    /// <summary>
    /// Tek batch: PostgreSQL batch'i örtük tek transaction'dır (tek Sync), yani satırlar tek commit ve tek WAL senkronuyla
    /// yazılır; biri hata verirse hiçbiri yazılmaz.
    /// </summary>
    public async ValueTask UpsertManyAsync(IReadOnlyList<CatalogEntry> entries, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(entries);
        if (entries.Count == 0)
        {
            return;
        }
        await using var batch = db.CreateBatch();
        foreach (var entry in entries)
        {
            var command = new NpgsqlBatchCommand(UpsertSql);
            AddUpsertParameters(command.Parameters, entry);
            batch.BatchCommands.Add(command);
        }
        await batch.ExecuteNonQueryAsync(ct);
    }

    private static void AddUpsertParameters(NpgsqlParameterCollection p, CatalogEntry e)
    {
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
        p.Add(Nullable(e.StateTransitionCount, NpgsqlDbType.Bigint));
    }

    public async ValueTask<CatalogPage> ListAsync(CatalogListRequest request, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentOutOfRangeException.ThrowIfLessThan(request.PageSize, 1);
        await using var select = db.CreateCommand();
        PrepareList(select, request);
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

    /// <summary>Liste sorgusunun SQL'i ve parametreleri (testler aynı komutu EXPLAIN ile inceler).</summary>
    internal static void PrepareList(NpgsqlCommand select, CatalogListRequest request)
    {
        // Satır değeri karşılaştırması: indeksin sırasıyla (hepsi azalan) aranır, önceki sayfalar taranmaz.
        string after = request.After is null ? "" : $" AND ({CloseKey}, start_time, run_id) < ({CursorKey}, $4, $5)";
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
    }

    /// <summary>Sayım sorgusunun SQL'i ve parametreleri (testler aynı komutu EXPLAIN ile inceler).</summary>
    internal static void PrepareCount(NpgsqlCommand count, CatalogCountRequest request)
    {
        count.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = request.Realm.Value });
        string where = request.Filter is { } filter ? " AND " + new PostgresCatalogFilter(count.Parameters).Render(filter) : "";
        count.CommandText = request.GroupBy is not { } group
            ? $"SELECT COUNT(*) FROM executions_visibility WHERE realm_id = $1{where}"
            : $"SELECT {group.Name}, COUNT(*) FROM executions_visibility WHERE realm_id = $1{where} GROUP BY {group.Name} ORDER BY {group.Name}";
    }

    public async ValueTask<CatalogCount> CountAsync(CatalogCountRequest request, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(request);
        await using var count = db.CreateCommand();
        PrepareCount(count, request);
        if (request.GroupBy is null)
        {
            return new CatalogCount((long)(await count.ExecuteScalarAsync(ct))!, []);
        }
        var groups = new List<CatalogGroup>();
        await using var r = await count.ExecuteReaderAsync(ct);
        while (await r.ReadAsync(ct))
        {
            object? value = r.IsDBNull(0) ? null : r.GetValue(0);
            groups.Add(new CatalogGroup(value is short s ? (long)s : value, r.GetInt64(1)));
        }
        return new CatalogCount(groups.Sum(g => g.Count), groups);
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
            await using var unmark = new NpgsqlCommand("DELETE FROM search_attribute_scrub WHERE realm_id = $1 AND column_name = $2", conn, tx);
            unmark.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = realm.Value });
            unmark.Parameters.Add(new NpgsqlParameter<string> { TypedValue = alias.Column });
            await unmark.ExecuteNonQueryAsync(ct);
        }
        await tx.CommitAsync(ct);
        return true;
    }

    public async ValueTask RemoveSearchAttributesAsync(RealmId realm, IReadOnlyCollection<string> names, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(names);
        // Tek ifade (tek transaction): silinen takma adların sütunları temizlenecek diye işaretlenir.
        await using var delete = db.CreateCommand(
            "WITH removed AS (DELETE FROM search_attributes WHERE realm_id = $1 AND name = ANY($2) RETURNING realm_id, column_name, name, value_type) " +
            "INSERT INTO search_attribute_scrub (realm_id, column_name, name, value_type, removed_at) " +
            "SELECT realm_id, column_name, name, value_type, now() FROM removed " +
            "ON CONFLICT (realm_id, column_name) DO UPDATE SET name = excluded.name, value_type = excluded.value_type, removed_at = excluded.removed_at");
        delete.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = realm.Value });
        delete.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = [.. names] });
        await delete.ExecuteNonQueryAsync(ct);
    }

    public async ValueTask<IReadOnlyList<SearchAttributeScrub>> ListSearchAttributeScrubsAsync(CancellationToken ct)
    {
        await using var select = db.CreateCommand("SELECT realm_id, column_name, name, value_type, removed_at FROM search_attribute_scrub ORDER BY removed_at");
        var scrubs = new List<SearchAttributeScrub>();
        await using var reader = await select.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            scrubs.Add(new SearchAttributeScrub(new RealmId(reader.GetGuid(0)), reader.GetString(1), reader.GetString(2),
                (CatalogValueType)reader.GetInt16(3), reader.GetFieldValue<DateTimeOffset>(4)));
        }
        return scrubs;
    }

    public async ValueTask<int> ScrubSearchAttributeColumnAsync(RealmId realm, string column, int limit, TimeSpan settle, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        // Sütun adı SQL'e yazılır: yalnızca önceden ayrılmış sütunlar.
        if (!VisibilityQueries.PreallocatedColumns.ContainsKey(column))
        {
            throw new ArgumentException($"Unknown search attribute column '{column}'.", nameof(column));
        }
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        // İşaret kilitlenir: aynı attribute'un eşzamanlı yeniden eklenmesi (işareti siler) bu partiyle sıralanır, yeniden
        // eklenen değerler silinmez.
        bool settled;
        await using (var marked = new NpgsqlCommand(
            "SELECT removed_at <= now() - $3 FROM search_attribute_scrub WHERE realm_id = $1 AND column_name = $2 FOR UPDATE", conn, tx))
        {
            marked.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = realm.Value });
            marked.Parameters.Add(new NpgsqlParameter<string> { TypedValue = column });
            marked.Parameters.Add(new NpgsqlParameter<TimeSpan> { TypedValue = settle });
            if (await marked.ExecuteScalarAsync(ct) is not bool isSettled)
            {
                await tx.RollbackAsync(ct);
                return 0; // işaret yok: temizlenmiş ya da aynı attribute yeniden eklenmiş
            }
            settled = isSettled;
        }
        int scrubbed;
        await using (var update = new NpgsqlCommand(
            $"UPDATE executions_visibility SET search_attributes = search_attributes - '{column}' WHERE (realm_id, run_id) IN " +
            $"(SELECT realm_id, run_id FROM executions_visibility WHERE realm_id = $1 AND {column.ToLowerInvariant()} IS NOT NULL LIMIT $2)", conn, tx))
        {
            update.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = realm.Value });
            update.Parameters.Add(new NpgsqlParameter<int> { TypedValue = limit });
            scrubbed = await update.ExecuteNonQueryAsync(ct);
        }
        if (settled && scrubbed < limit)
        {
            await using var done = new NpgsqlCommand("DELETE FROM search_attribute_scrub WHERE realm_id = $1 AND column_name = $2", conn, tx);
            done.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = realm.Value });
            done.Parameters.Add(new NpgsqlParameter<string> { TypedValue = column });
            await done.ExecuteNonQueryAsync(ct);
        }
        await tx.CommitAsync(ct);
        return scrubbed;
    }

    private const string NamespaceColumns =
        "id, name, state, description, owner_email, retention_ms, data, version, created_at, updated_at, former_name, deleted_at, purged_at";

    public async ValueTask<IReadOnlyList<NamespaceRecord>> ListNamespacesAsync(CancellationToken ct)
    {
        await using var select = db.CreateCommand($"SELECT {NamespaceColumns} FROM namespaces");
        var records = new List<NamespaceRecord>();
        await using var reader = await select.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            records.Add(new NamespaceRecord(
                new RealmId(reader.GetGuid(0)),
                reader.GetString(1),
                (Temporalio.Api.Enums.V1.NamespaceState)reader.GetInt16(2),
                reader.GetString(3),
                reader.GetString(4),
                TimeSpan.FromMilliseconds(reader.GetInt64(5)),
                Seyir.Core.Realms.NamespaceData.Decode(reader.GetString(6)),
                reader.GetInt64(7),
                reader.GetFieldValue<DateTimeOffset>(8),
                reader.GetFieldValue<DateTimeOffset>(9),
                reader.IsDBNull(10) ? null : reader.GetString(10),
                reader.IsDBNull(11) ? null : reader.GetFieldValue<DateTimeOffset>(11),
                reader.IsDBNull(12) ? null : reader.GetFieldValue<DateTimeOffset>(12)));
        }
        return records;
    }

    public async ValueTask<bool> InsertNamespaceAsync(NamespaceRecord record, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(record);
        // Hedefsiz DO NOTHING: kimlik ya da ad çakışması satırı eklemez.
        await using var insert = db.CreateCommand(
            $"INSERT INTO namespaces ({NamespaceColumns}) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13) ON CONFLICT DO NOTHING");
        AddNamespace(insert.Parameters, record);
        return await insert.ExecuteNonQueryAsync(ct) == 1;
    }

    public async ValueTask<bool> UpdateNamespaceAsync(NamespaceRecord record, long expectedVersion, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(record);
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        await using var update = new NpgsqlCommand(
            "UPDATE namespaces SET name = $2, state = $3, description = $4, owner_email = $5, retention_ms = $6, data = $7, version = $8, " +
            "created_at = $9, updated_at = $10, former_name = $11, deleted_at = $12, purged_at = $13 WHERE id = $1 AND version = $14 " +
            "AND NOT EXISTS (SELECT 1 FROM namespaces other WHERE other.name = $2 AND other.id != $1)", conn, tx);
        AddNamespace(update.Parameters, record);
        update.Parameters.Add(new NpgsqlParameter<long> { TypedValue = expectedVersion });
        try
        {
            if (await update.ExecuteNonQueryAsync(ct) != 1)
            {
                return false;
            }
            if (record.PurgedAt is not null)
            {
                // Temizlik bitti: cell ilerleme kayıtları artık gereksiz.
                await using var progress = new NpgsqlCommand("DELETE FROM namespace_purge WHERE namespace_id = $1", conn, tx);
                progress.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = record.Id.Value });
                await progress.ExecuteNonQueryAsync(ct);
            }
            await tx.CommitAsync(ct);
            return true;
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UniqueViolation)
        {
            return false; // ad eşzamanlı olarak başka kayda verildi
        }
    }

    private static void AddNamespace(NpgsqlParameterCollection p, NamespaceRecord r)
    {
        p.Add(new NpgsqlParameter<Guid> { TypedValue = r.Id.Value });
        p.Add(new NpgsqlParameter<string> { TypedValue = r.Name });
        p.Add(new NpgsqlParameter<short> { TypedValue = (short)r.State });
        p.Add(new NpgsqlParameter<string> { TypedValue = r.Description });
        p.Add(new NpgsqlParameter<string> { TypedValue = r.OwnerEmail });
        p.Add(new NpgsqlParameter<long> { TypedValue = (long)r.Retention.TotalMilliseconds });
        p.Add(new NpgsqlParameter<string> { TypedValue = Seyir.Core.Realms.NamespaceData.Encode(r.Data) });
        p.Add(new NpgsqlParameter<long> { TypedValue = r.Version });
        p.Add(new NpgsqlParameter<DateTimeOffset> { TypedValue = r.CreatedAt.ToUniversalTime() });
        p.Add(new NpgsqlParameter<DateTimeOffset> { TypedValue = r.UpdatedAt.ToUniversalTime() });
        p.Add(Nullable(r.FormerName, NpgsqlDbType.Text));
        p.Add(Nullable(r.DeletedAt?.ToUniversalTime(), NpgsqlDbType.TimestampTz));
        p.Add(Nullable(r.PurgedAt?.ToUniversalTime(), NpgsqlDbType.TimestampTz));
    }

    public async ValueTask MarkCellPurgedAsync(RealmId realm, CellId cell, CancellationToken ct)
    {
        await using var insert = db.CreateCommand(
            // Namespace temizlendi diye işaretlendiyse (ilerleme kayıtları silindi) geç kalan düğüm yetim kayıt bırakmasın.
            // FOR SHARE: temizlendi işaretinin eşzamanlı yazısıyla sıralanır (READ COMMITTED'da da yetim kayıt kalmaz).
            "INSERT INTO namespace_purge (namespace_id, cell_no, done_at) SELECT $1, $2, now() "
            + "WHERE EXISTS (SELECT 1 FROM namespaces WHERE id = $1 AND purged_at IS NULL FOR SHARE) ON CONFLICT DO NOTHING");
        insert.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = realm.Value });
        insert.Parameters.Add(new NpgsqlParameter<int> { TypedValue = cell.Value });
        await insert.ExecuteNonQueryAsync(ct);
    }

    public async ValueTask<int> CountPurgedCellsAsync(RealmId realm, CancellationToken ct)
    {
        await using var select = db.CreateCommand("SELECT COUNT(*) FROM namespace_purge WHERE namespace_id = $1");
        select.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = realm.Value });
        return Convert.ToInt32(await select.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture);
    }

    public async ValueTask DeleteExecutionAsync(RealmId realm, Guid runId, CancellationToken ct)
    {
        await using var delete = db.CreateCommand("DELETE FROM executions_visibility WHERE realm_id = $1 AND run_id = $2");
        delete.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = realm.Value });
        delete.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = runId });
        await delete.ExecuteNonQueryAsync(ct);
    }

    public async ValueTask<int> DeleteRealmVisibilityAsync(RealmId realm, int limit, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        int deleted;
        await using (var delete = new NpgsqlCommand(
            "DELETE FROM executions_visibility WHERE (realm_id, run_id) IN " +
            "(SELECT realm_id, run_id FROM executions_visibility WHERE realm_id = $1 LIMIT $2)", conn, tx))
        {
            delete.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = realm.Value });
            delete.Parameters.Add(new NpgsqlParameter<int> { TypedValue = limit });
            deleted = await delete.ExecuteNonQueryAsync(ct);
        }
        if (deleted < limit)
        {
            foreach (string table in (string[])["search_attributes", "search_attribute_scrub"])
            {
                await using var aliases = new NpgsqlCommand($"DELETE FROM {table} WHERE realm_id = $1", conn, tx);
                aliases.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = realm.Value });
                await aliases.ExecuteNonQueryAsync(ct);
            }
        }
        await tx.CommitAsync(ct);
        return deleted;
    }

    private static NpgsqlParameter Nullable(object? value, NpgsqlDbType type) =>
        new() { NpgsqlDbType = type, Value = value ?? DBNull.Value };
}
