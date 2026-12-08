using Microsoft.Data.Sqlite;
using Seyir.Core;
using Seyir.Core.Ports;
using Seyir.Core.Visibility;

namespace Seyir.Persistence.Sqlite;

/// <summary>
/// ICatalogStore'un SQLite uygulaması (Temporal: SQLite visibility store). Zamanlar Unix mikrosaniye; sıralama
/// Temporal SQL'inki: kapanış zamanı azalan (çalışanlar önde), başlangıç azalan; eşitlikte run kimliği azalan
/// (sayfa sınırı tek satır değeri karşılaştırmasıyla indeksten aransın).
/// </summary>
public sealed class SqliteCatalogStore(SqliteDatabase db) : ICatalogStore
{
    /// <summary>Çalışan run'ın sıralamadaki kapanış zamanı (Temporal: 9999-12-31).</summary>
    private const long OpenCloseKey = long.MaxValue;

    private const string Columns =
        "realm_id, run_id, version, workflow_id, workflow_type_name, task_queue, status, start_time, execution_time, close_time, " +
        "history_length, history_size_bytes, execution_duration, parent_workflow_id, parent_run_id, root_workflow_id, root_run_id, " +
        "search_attributes, info, info_codec, info_ver, state_transition_count";

    public ValueTask UpsertAsync(CatalogEntry entry, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(entry);
        return Write([entry], ct);
    }

    /// <summary>Satırlar tek yazı transaction'ında (tek commit).</summary>
    public ValueTask UpsertManyAsync(IReadOnlyList<CatalogEntry> entries, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(entries);
        return entries.Count == 0 ? ValueTask.CompletedTask : Write(entries, ct);
    }

    private async ValueTask Write(IReadOnlyList<CatalogEntry> entries, CancellationToken ct) =>
        await db.WriteAsync(async (conn, tx, token) =>
        {
            foreach (var e in entries)
            {
                await UpsertOneAsync(conn, tx, e, token);
            }
            return true;
        }, ct);

    private static async ValueTask UpsertOneAsync(SqliteConnection conn, SqliteTransaction tx, CatalogEntry e, CancellationToken token)
    {
        await using var upsert = conn.CreateCommand();
        upsert.Transaction = tx;
        upsert.CommandText =
            $"INSERT INTO executions_visibility ({Columns}) VALUES ($realm, $run, $version, $wid, $type, $tq, $status, $start, $exec, " +
            "$close, $hlen, $hsize, $dur, $pwid, $prun, $rwid, $rrun, $sa, $data, $codec, $ver, $stc) " +
            "ON CONFLICT (realm_id, run_id) DO UPDATE SET version = excluded.version, workflow_id = excluded.workflow_id, " +
            "workflow_type_name = excluded.workflow_type_name, task_queue = excluded.task_queue, status = excluded.status, " +
            "start_time = excluded.start_time, execution_time = excluded.execution_time, close_time = excluded.close_time, " +
            "history_length = excluded.history_length, history_size_bytes = excluded.history_size_bytes, " +
            "execution_duration = excluded.execution_duration, parent_workflow_id = excluded.parent_workflow_id, " +
            "parent_run_id = excluded.parent_run_id, root_workflow_id = excluded.root_workflow_id, root_run_id = excluded.root_run_id, " +
            "search_attributes = excluded.search_attributes, info = excluded.info, info_codec = excluded.info_codec, info_ver = excluded.info_ver, " +
            "state_transition_count = excluded.state_transition_count " +
            "WHERE excluded.version >= executions_visibility.version;";
        var p = upsert.Parameters;
        p.AddWithValue("$realm", e.Realm.Value.ToByteArray());
        p.AddWithValue("$run", e.RunId.ToByteArray());
        p.AddWithValue("$version", e.Version);
        p.AddWithValue("$wid", e.FlowId);
        p.AddWithValue("$type", e.WorkflowType);
        p.AddWithValue("$tq", e.TaskQueue);
        p.AddWithValue("$status", e.Status);
        p.AddWithValue("$start", Micros(e.StartTime));
        p.AddWithValue("$exec", Micros(e.ExecutionTime));
        p.AddWithValue("$close", e.CloseTime is { } close ? Micros(close) : (object)DBNull.Value);
        p.AddWithValue("$hlen", (object?)e.HistoryLength ?? DBNull.Value);
        p.AddWithValue("$stc", (object?)e.StateTransitionCount ?? DBNull.Value);
        p.AddWithValue("$hsize", (object?)e.HistorySizeBytes ?? DBNull.Value);
        p.AddWithValue("$dur", (object?)e.ExecutionDurationNanos ?? DBNull.Value);
        p.AddWithValue("$pwid", (object?)e.ParentFlowId ?? DBNull.Value);
        p.AddWithValue("$prun", (object?)e.ParentRunId ?? DBNull.Value);
        p.AddWithValue("$rwid", e.RootFlowId);
        p.AddWithValue("$rrun", e.RootRunId);
        p.AddWithValue("$sa", (object?)e.SearchAttributes ?? DBNull.Value);
        SqliteBlobs.Add(upsert, e.Info);
        await upsert.ExecuteNonQueryAsync(token);
    }

    public async ValueTask<CatalogPage> ListAsync(CatalogListRequest request, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentOutOfRangeException.ThrowIfLessThan(request.PageSize, 1);
        await using var conn = await db.OpenAsync(ct);
        await using var select = conn.CreateCommand();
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
            long ck = r.GetInt64(0);
            last = new CatalogCursor(ck == OpenCloseKey ? null : FromMicros(ck), FromMicros(r.GetInt64(1)), new Guid(r.GetFieldValue<byte[]>(2)));
            executions.Add(SqliteBlobs.Read(r, 3));
        }
        return new CatalogPage(executions, more ? last : null);
    }

    /// <summary>Liste sorgusunun SQL'i ve parametreleri (testler aynı komutu EXPLAIN QUERY PLAN ile inceler).</summary>
    internal static void PrepareList(SqliteCommand select, CatalogListRequest request)
    {
        const string closeKey = "COALESCE(close_time, 9223372036854775807)";
        // Satır değeri karşılaştırması: indeksin sırasıyla (hepsi azalan) aranır, önceki sayfalar taranmaz.
        string after = request.After is null ? "" : $" AND ({closeKey}, start_time, run_id) < ($ck, $st, $rid)";
        string where = request.Filter is { } filter ? " AND " + new SqliteCatalogFilter(select).Render(filter) : "";
        select.CommandText =
            $"SELECT {closeKey}, start_time, run_id, info, info_codec, info_ver FROM executions_visibility " +
            $"WHERE realm_id = $realm{where}{after} ORDER BY {closeKey} DESC, start_time DESC, run_id DESC LIMIT $limit;";
        select.Parameters.AddWithValue("$realm", request.Realm.Value.ToByteArray());
        select.Parameters.AddWithValue("$limit", request.PageSize + 1); // bir fazlası: sonraki sayfa var mı
        if (request.After is { } cursor)
        {
            select.Parameters.AddWithValue("$ck", cursor.CloseTime is { } c ? Micros(c) : OpenCloseKey);
            select.Parameters.AddWithValue("$st", Micros(cursor.StartTime));
            select.Parameters.AddWithValue("$rid", cursor.RunId.ToByteArray());
        }
    }

    /// <summary>Sayım sorgusunun SQL'i ve parametreleri (testler aynı komutu EXPLAIN QUERY PLAN ile inceler).</summary>
    internal static void PrepareCount(SqliteCommand count, CatalogCountRequest request)
    {
        string where = request.Filter is { } filter ? " AND " + new SqliteCatalogFilter(count).Render(filter) : "";
        count.Parameters.AddWithValue("$realm", request.Realm.Value.ToByteArray());
        count.CommandText = request.GroupBy is not { } group
            ? $"SELECT COUNT(*) FROM executions_visibility WHERE realm_id = $realm{where};"
            : $"SELECT {group.Name}, COUNT(*) FROM executions_visibility WHERE realm_id = $realm{where} GROUP BY {group.Name} ORDER BY {group.Name};";
    }

    public async ValueTask<CatalogCount> CountAsync(CatalogCountRequest request, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(request);
        await using var conn = await db.OpenAsync(ct);
        await using var count = conn.CreateCommand();
        PrepareCount(count, request);
        if (request.GroupBy is null)
        {
            return new CatalogCount((long)(await count.ExecuteScalarAsync(ct))!, []);
        }
        var groups = new List<CatalogGroup>();
        await using var r = await count.ExecuteReaderAsync(ct);
        while (await r.ReadAsync(ct))
        {
            groups.Add(new CatalogGroup(r.IsDBNull(0) ? null : r.GetValue(0), r.GetInt64(1)));
        }
        return new CatalogCount(groups.Sum(g => g.Count), groups);
    }

    public async ValueTask<IReadOnlyList<SearchAttributeAlias>> ListSearchAttributesAsync(RealmId realm, CancellationToken ct)
    {
        await using var conn = await db.OpenAsync(ct);
        await using var select = conn.CreateCommand();
        select.CommandText = "SELECT name, column_name, value_type FROM search_attributes WHERE realm_id = $realm ORDER BY name;";
        select.Parameters.AddWithValue("$realm", realm.Value.ToByteArray());
        var aliases = new List<SearchAttributeAlias>();
        await using var reader = await select.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            aliases.Add(new SearchAttributeAlias(reader.GetString(0), reader.GetString(1), (CatalogValueType)reader.GetInt32(2)));
        }
        return aliases;
    }

    public async ValueTask<bool> AddSearchAttributesAsync(RealmId realm, IReadOnlyList<SearchAttributeAlias> aliases, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(aliases);
        try
        {
            return await db.WriteAsync(async (conn, tx, token) =>
            {
                foreach (var alias in aliases)
                {
                    await using var insert = conn.CreateCommand();
                    insert.Transaction = tx;
                    // Hedefsiz DO NOTHING: ad ya da sütun çakışması (eşzamanlı kayıt) satırı eklemez, hepsi geri alınır.
                    insert.CommandText = "INSERT INTO search_attributes (realm_id, name, column_name, value_type) " +
                                         "VALUES ($realm, $name, $column, $type) ON CONFLICT DO NOTHING;";
                    insert.Parameters.AddWithValue("$realm", realm.Value.ToByteArray());
                    insert.Parameters.AddWithValue("$name", alias.Name);
                    insert.Parameters.AddWithValue("$column", alias.Column);
                    insert.Parameters.AddWithValue("$type", (int)alias.Type);
                    if (await insert.ExecuteNonQueryAsync(token) == 0)
                    {
                        throw new RegistrationConflictException();
                    }
                    await using var unmark = conn.CreateCommand();
                    unmark.Transaction = tx;
                    unmark.CommandText = "DELETE FROM search_attribute_scrub WHERE realm_id = $realm AND column_name = $column;";
                    unmark.Parameters.AddWithValue("$realm", realm.Value.ToByteArray());
                    unmark.Parameters.AddWithValue("$column", alias.Column);
                    await unmark.ExecuteNonQueryAsync(token);
                }
                return true;
            }, ct);
        }
        catch (RegistrationConflictException)
        {
            return false;
        }
    }

    public async ValueTask RemoveSearchAttributesAsync(RealmId realm, IReadOnlyCollection<string> names, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(names);
        await db.WriteAsync(async (conn, tx, token) =>
        {
            foreach (string name in names)
            {
                await using var scrub = conn.CreateCommand();
                scrub.Transaction = tx;
                scrub.CommandText = "INSERT INTO search_attribute_scrub (realm_id, column_name, name, value_type, removed_at) " +
                                    "SELECT realm_id, column_name, name, value_type, $at FROM search_attributes WHERE realm_id = $realm AND name = $name " +
                                    "ON CONFLICT (realm_id, column_name) DO UPDATE SET name = excluded.name, value_type = excluded.value_type, " +
                                    "removed_at = excluded.removed_at;";
                scrub.Parameters.AddWithValue("$realm", realm.Value.ToByteArray());
                scrub.Parameters.AddWithValue("$name", name);
                scrub.Parameters.AddWithValue("$at", Micros(DateTimeOffset.UtcNow));
                await scrub.ExecuteNonQueryAsync(token);
                await using var delete = conn.CreateCommand();
                delete.Transaction = tx;
                delete.CommandText = "DELETE FROM search_attributes WHERE realm_id = $realm AND name = $name;";
                delete.Parameters.AddWithValue("$realm", realm.Value.ToByteArray());
                delete.Parameters.AddWithValue("$name", name);
                await delete.ExecuteNonQueryAsync(token);
            }
            return true;
        }, ct);
    }

    public async ValueTask<IReadOnlyList<SearchAttributeScrub>> ListSearchAttributeScrubsAsync(CancellationToken ct)
    {
        await using var conn = await db.OpenAsync(ct);
        await using var select = conn.CreateCommand();
        select.CommandText = "SELECT realm_id, column_name, name, value_type, removed_at FROM search_attribute_scrub ORDER BY removed_at;";
        var scrubs = new List<SearchAttributeScrub>();
        await using var reader = await select.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            scrubs.Add(new SearchAttributeScrub(new RealmId(new Guid((byte[])reader.GetValue(0))), reader.GetString(1), reader.GetString(2),
                (CatalogValueType)reader.GetInt32(3), FromMicros(reader.GetInt64(4))));
        }
        return scrubs;
    }

    public ValueTask<int> ScrubSearchAttributeColumnAsync(RealmId realm, string column, int limit, TimeSpan settle, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        // Sütun adı SQL'e yazılır: yalnızca önceden ayrılmış sütunlar.
        if (!VisibilityQueries.PreallocatedColumns.ContainsKey(column))
        {
            throw new ArgumentException($"Unknown search attribute column '{column}'.", nameof(column));
        }
        return db.WriteAsync(async (conn, tx, token) =>
        {
            await using var marked = conn.CreateCommand();
            marked.Transaction = tx;
            marked.CommandText = "SELECT removed_at FROM search_attribute_scrub WHERE realm_id = $realm AND column_name = $column;";
            marked.Parameters.AddWithValue("$realm", realm.Value.ToByteArray());
            marked.Parameters.AddWithValue("$column", column);
            if (await marked.ExecuteScalarAsync(token) is not long removedAt)
            {
                return 0; // işaret yok: temizlenmiş ya da aynı attribute yeniden eklenmiş
            }
            await using var update = conn.CreateCommand();
            update.Transaction = tx;
            update.CommandText = $"UPDATE executions_visibility SET search_attributes = json_remove(search_attributes, '$.{column}') " +
                                 $"WHERE id IN (SELECT id FROM executions_visibility WHERE realm_id = $realm AND {column} IS NOT NULL LIMIT $limit);";
            update.Parameters.AddWithValue("$realm", realm.Value.ToByteArray());
            update.Parameters.AddWithValue("$limit", limit);
            int scrubbed = await update.ExecuteNonQueryAsync(token);
            if (scrubbed < limit && FromMicros(removedAt) <= DateTimeOffset.UtcNow - settle)
            {
                await using var done = conn.CreateCommand();
                done.Transaction = tx;
                done.CommandText = "DELETE FROM search_attribute_scrub WHERE realm_id = $realm AND column_name = $column;";
                done.Parameters.AddWithValue("$realm", realm.Value.ToByteArray());
                done.Parameters.AddWithValue("$column", column);
                await done.ExecuteNonQueryAsync(token);
            }
            return scrubbed;
        }, ct);
    }

    private const string NamespaceColumns =
        "id, name, state, description, owner_email, retention_ms, data, version, created_at, updated_at, former_name, deleted_at, purged_at";

    public async ValueTask<IReadOnlyList<NamespaceRecord>> ListNamespacesAsync(CancellationToken ct)
    {
        await using var conn = await db.OpenAsync(ct);
        await using var select = conn.CreateCommand();
        select.CommandText = $"SELECT {NamespaceColumns} FROM namespaces;";
        var records = new List<NamespaceRecord>();
        await using var reader = await select.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            records.Add(new NamespaceRecord(
                new RealmId(new Guid((byte[])reader[0])),
                reader.GetString(1),
                (Temporalio.Api.Enums.V1.NamespaceState)reader.GetInt32(2),
                reader.GetString(3),
                reader.GetString(4),
                TimeSpan.FromMilliseconds(reader.GetInt64(5)),
                Seyir.Core.Realms.NamespaceData.Decode(reader.GetString(6)),
                reader.GetInt64(7),
                FromMicros(reader.GetInt64(8)),
                FromMicros(reader.GetInt64(9)),
                reader.IsDBNull(10) ? null : reader.GetString(10),
                reader.IsDBNull(11) ? null : FromMicros(reader.GetInt64(11)),
                reader.IsDBNull(12) ? null : FromMicros(reader.GetInt64(12))));
        }
        return records;
    }

    public async ValueTask<bool> InsertNamespaceAsync(NamespaceRecord record, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(record);
        return await db.WriteAsync(async (conn, tx, token) =>
        {
            await using var insert = conn.CreateCommand();
            insert.Transaction = tx;
            // Hedefsiz DO NOTHING: kimlik ya da ad çakışması satırı eklemez.
            insert.CommandText = $"INSERT INTO namespaces ({NamespaceColumns}) VALUES ($id, $name, $state, $description, $owner, $retention, " +
                                 "$data, $version, $created, $updated, $former, $deleted, $purged) ON CONFLICT DO NOTHING;";
            AddNamespace(insert.Parameters, record);
            return await insert.ExecuteNonQueryAsync(token) == 1;
        }, ct);
    }

    public async ValueTask<bool> UpdateNamespaceAsync(NamespaceRecord record, long expectedVersion, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(record);
        return await db.WriteAsync(async (conn, tx, token) =>
        {
            await using var taken = conn.CreateCommand();
            taken.Transaction = tx;
            taken.CommandText = "SELECT 1 FROM namespaces WHERE name = $name AND id != $id;";
            taken.Parameters.AddWithValue("$name", record.Name);
            taken.Parameters.AddWithValue("$id", record.Id.Value.ToByteArray());
            if (await taken.ExecuteScalarAsync(token) is not null)
            {
                return false;
            }
            await using var update = conn.CreateCommand();
            update.Transaction = tx;
            update.CommandText = "UPDATE namespaces SET name = $name, state = $state, description = $description, owner_email = $owner, " +
                                 "retention_ms = $retention, data = $data, version = $version, created_at = $created, updated_at = $updated, " +
                                 "former_name = $former, deleted_at = $deleted, purged_at = $purged WHERE id = $id AND version = $expected;";
            AddNamespace(update.Parameters, record);
            update.Parameters.AddWithValue("$expected", expectedVersion);
            if (await update.ExecuteNonQueryAsync(token) != 1)
            {
                return false;
            }
            if (record.PurgedAt is not null)
            {
                // Temizlik bitti: cell ilerleme kayıtları artık gereksiz.
                await using var progress = conn.CreateCommand();
                progress.Transaction = tx;
                progress.CommandText = "DELETE FROM namespace_purge WHERE namespace_id = $id;";
                progress.Parameters.AddWithValue("$id", record.Id.Value.ToByteArray());
                await progress.ExecuteNonQueryAsync(token);
            }
            return true;
        }, ct);
    }

    private static void AddNamespace(SqliteParameterCollection p, NamespaceRecord r)
    {
        p.AddWithValue("$id", r.Id.Value.ToByteArray());
        p.AddWithValue("$name", r.Name);
        p.AddWithValue("$state", (int)r.State);
        p.AddWithValue("$description", r.Description);
        p.AddWithValue("$owner", r.OwnerEmail);
        p.AddWithValue("$retention", (long)r.Retention.TotalMilliseconds);
        p.AddWithValue("$data", Seyir.Core.Realms.NamespaceData.Encode(r.Data));
        p.AddWithValue("$version", r.Version);
        p.AddWithValue("$created", Micros(r.CreatedAt));
        p.AddWithValue("$updated", Micros(r.UpdatedAt));
        p.AddWithValue("$former", (object?)r.FormerName ?? DBNull.Value);
        p.AddWithValue("$deleted", r.DeletedAt is { } d ? Micros(d) : DBNull.Value);
        p.AddWithValue("$purged", r.PurgedAt is { } purged ? Micros(purged) : DBNull.Value);
    }

    public async ValueTask MarkCellPurgedAsync(RealmId realm, CellId cell, CancellationToken ct) =>
        await db.WriteAsync(async (conn, tx, token) =>
        {
            await using var insert = conn.CreateCommand();
            insert.Transaction = tx;
            // Namespace temizlendi diye işaretlendiyse (ilerleme kayıtları silindi) geç kalan düğüm yetim kayıt bırakmasın.
            insert.CommandText = "INSERT INTO namespace_purge (namespace_id, cell_no, done_at) SELECT $id, $cell, $at "
                + "WHERE EXISTS (SELECT 1 FROM namespaces WHERE id = $id AND purged_at IS NULL) ON CONFLICT DO NOTHING;";
            insert.Parameters.AddWithValue("$id", realm.Value.ToByteArray());
            insert.Parameters.AddWithValue("$cell", cell.Value);
            insert.Parameters.AddWithValue("$at", Micros(DateTimeOffset.UtcNow));
            await insert.ExecuteNonQueryAsync(token);
            return true;
        }, ct);

    public async ValueTask<int> CountPurgedCellsAsync(RealmId realm, CancellationToken ct)
    {
        await using var conn = await db.OpenAsync(ct);
        await using var select = conn.CreateCommand();
        select.CommandText = "SELECT COUNT(*) FROM namespace_purge WHERE namespace_id = $id;";
        select.Parameters.AddWithValue("$id", realm.Value.ToByteArray());
        return Convert.ToInt32(await select.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture);
    }

    public async ValueTask DeleteExecutionAsync(RealmId realm, Guid runId, CancellationToken ct) =>
        await db.WriteAsync(async (conn, tx, token) =>
        {
            await using var delete = conn.CreateCommand();
            delete.Transaction = tx;
            delete.CommandText = "DELETE FROM executions_visibility WHERE realm_id = $realm AND run_id = $run;";
            delete.Parameters.AddWithValue("$realm", realm.Value.ToByteArray());
            delete.Parameters.AddWithValue("$run", runId.ToByteArray());
            return await delete.ExecuteNonQueryAsync(token);
        }, ct);

    public ValueTask<int> DeleteRealmVisibilityAsync(RealmId realm, int limit, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        return db.WriteAsync(async (conn, tx, token) =>
        {
            await using var delete = conn.CreateCommand();
            delete.Transaction = tx;
            delete.CommandText = "DELETE FROM executions_visibility WHERE id IN " +
                                 "(SELECT id FROM executions_visibility WHERE realm_id = $realm LIMIT $limit);";
            delete.Parameters.AddWithValue("$realm", realm.Value.ToByteArray());
            delete.Parameters.AddWithValue("$limit", limit);
            int deleted = await delete.ExecuteNonQueryAsync(token);
            if (deleted < limit)
            {
                await using var aliases = conn.CreateCommand();
                aliases.Transaction = tx;
                aliases.CommandText = "DELETE FROM search_attributes WHERE realm_id = $realm; DELETE FROM search_attribute_scrub WHERE realm_id = $realm;";
                aliases.Parameters.AddWithValue("$realm", realm.Value.ToByteArray());
                await aliases.ExecuteNonQueryAsync(token);
            }
            return deleted;
        }, ct);
    }

    /// <summary>Kayıt çakıştı: transaction geri alınsın diye fırlatılır.</summary>
    private sealed class RegistrationConflictException : Exception;

    /// <summary>Unix mikrosaniye (DateTimeOffset'in 100 ns'lik tik'i kırpılır).</summary>
    internal static long Micros(DateTimeOffset t) => (t.UtcTicks - DateTimeOffset.UnixEpoch.UtcTicks) / 10;

    internal static DateTimeOffset FromMicros(long micros) => DateTimeOffset.UnixEpoch.AddTicks(micros * 10);
}
