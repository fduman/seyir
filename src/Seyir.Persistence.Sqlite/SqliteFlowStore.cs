using Microsoft.Data.Sqlite;
using Seyir.Core;
using Seyir.Core.Ports;

namespace Seyir.Persistence.Sqlite;

/// <summary>
/// IFlowStore'un SQLite uygulaması. Her yazı tek bir BEGIN IMMEDIATE transaction'ıdır: önce bütün koşullar
/// (cell epoch'u, kayıt sürümü, current işaretçisi) kontrol edilir, hiçbiri tutmazsa hiçbir şey yazılmadan sonuç döner;
/// tutarsa yazının journal düğümleri, durum, haritalar, gelen kutusu ve kuyruk task'ları birlikte yazılır (doğruluk kuralı 4).
/// SQLite tek yazarlı olduğundan okunan koşullar transaction boyunca değişmez.
/// </summary>
public sealed class SqliteFlowStore(SqliteDatabase db) : IFlowStore
{
    public ValueTask<CreateFlowResult> CreateAsync(CreateFlowRequest request, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(request);
        request.Validate();
        return db.WriteAsync(async (conn, tx, token) =>
        {
            var s = request.Snapshot;
            if (!await EpochMatchesAsync(conn, tx, request.Cell, request.Epoch, token))
            {
                return CreateFlowResult.LeaseLost;
            }

            var current = await ReadCurrentAsync(conn, tx, request.Cell, s.Flow.Realm, s.Flow.FlowId, token);
            bool allowed = request.Mode switch
            {
                FlowCreateMode.BrandNew => current is null,
                FlowCreateMode.ReplaceClosed => current is { Status: FlowRunStatus.Closed } c && c.RunId == request.PreviousRunId,
                _ => throw new ArgumentOutOfRangeException(nameof(request), request.Mode, "Unknown create mode."),
            };
            if (!allowed)
            {
                return new CreateFlowResult(FlowWriteOutcome.ConditionFailed, current);
            }

            await SqliteJournalWrites.AppendAllAsync(conn, tx, request.Journal, token);
            if (request.Mode == FlowCreateMode.BrandNew)
            {
                await InsertCurrentAsync(conn, tx, request.Cell, s, token);
            }
            else
            {
                await MoveCurrentAsync(conn, tx, request.Cell, request.PreviousRunId!.Value, s, token);
            }
            await InsertRunAsync(conn, tx, request.Cell, s, token);
            return CreateFlowResult.Committed;
        }, ct);
    }

    public ValueTask<FlowWriteOutcome> UpdateAsync(UpdateFlowRequest request, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(request);
        request.Validate();

        return db.WriteAsync(async (conn, tx, token) =>
        {
            var m = request.Mutation;
            var f = m.Flow;
            if (!await EpochMatchesAsync(conn, tx, request.Cell, request.Epoch, token))
            {
                return FlowWriteOutcome.LeaseLost;
            }

            long? version = await ScalarAsync<long>(conn, tx,
                "SELECT state_version FROM flow_run WHERE cell_no = $cell AND realm_id = $realm AND flow_id = $flow AND run_id = $run;",
                c => AddRunKey(c, request.Cell, f), token);
            if (version != m.ExpectedStateVersion)
            {
                return FlowWriteOutcome.ConditionFailed;
            }

            var current = await ReadCurrentAsync(conn, tx, request.Cell, f.Realm, f.FlowId, token);
            bool isCurrent = current is not null && current.RunId == f.RunId;
            if (isCurrent != (request.Mode == FlowUpdateMode.UpdateCurrent))
            {
                return FlowWriteOutcome.ConditionFailed;
            }
            if (request.NewRunBase is { } b && b != f && await ScalarAsync<long>(conn, tx,
                    "SELECT 1 FROM flow_run WHERE cell_no = $cell AND realm_id = $realm AND flow_id = $flow AND run_id = $run;",
                    c => AddRunKey(c, request.Cell, b), token) is null)
            {
                return FlowWriteOutcome.ConditionFailed; // reset'in tabanı silindi
            }

            // Bütün koşullar tuttu: yaz.
            await SqliteJournalWrites.AppendAllAsync(conn, tx, request.Journal, token);
            await ExecAsync(conn, tx,
                "UPDATE flow_run SET status = $status, exec_status = $exec, state_version = $version, next_entry_id = $next, last_write_version = $lwv, " +
                "info = $data, info_codec = $codec, info_ver = $ver " +
                "WHERE cell_no = $cell AND realm_id = $realm AND flow_id = $flow AND run_id = $run;",
                c =>
                {
                    AddRunKey(c, request.Cell, f);
                    c.Parameters.AddWithValue("$status", (int)m.Status);
                    c.Parameters.AddWithValue("$exec", m.ExecutionStatus);
                    c.Parameters.AddWithValue("$version", m.ExpectedStateVersion + 1);
                    c.Parameters.AddWithValue("$next", m.NextEntryId);
                    c.Parameters.AddWithValue("$lwv", m.LastWriteVersion);
                    SqliteBlobs.Add(c, m.Info);
                }, token);

            foreach (var (kind, key) in FlowParts.Deletes(m))
            {
                await ExecAsync(conn, tx,
                    "DELETE FROM flow_part WHERE cell_no = $cell AND realm_id = $realm AND flow_id = $flow AND run_id = $run AND part_kind = $kind AND part_key = $key;",
                    c =>
                    {
                        AddRunKey(c, request.Cell, f);
                        c.Parameters.AddWithValue("$kind", (int)kind);
                        c.Parameters.AddWithValue("$key", key);
                    }, token);
            }
            foreach (var (kind, key, data) in FlowParts.Upserts(m))
            {
                await UpsertPartAsync(conn, tx, request.Cell, f, kind, key, data, token);
            }

            if (m.ClearInbox)
            {
                await ExecAsync(conn, tx,
                    "DELETE FROM flow_inbox WHERE cell_no = $cell AND realm_id = $realm AND flow_id = $flow AND run_id = $run;",
                    c => AddRunKey(c, request.Cell, f), token);
            }
            if (m.AppendInbox is { } inbox)
            {
                // Ekleme: mevcut kayıtlara dokunmadan bir sonraki sıra numarasıyla.
                await ExecAsync(conn, tx,
                    "INSERT INTO flow_inbox (cell_no, realm_id, flow_id, run_id, seq, data, data_codec, data_ver) " +
                    "SELECT $cell, $realm, $flow, $run, COALESCE(MAX(seq), 0) + 1, $data, $codec, $ver FROM flow_inbox " +
                    "WHERE cell_no = $cell AND realm_id = $realm AND flow_id = $flow AND run_id = $run;",
                    c =>
                    {
                        AddRunKey(c, request.Cell, f);
                        SqliteBlobs.Add(c, inbox);
                    }, token);
            }

            await InsertTasksAsync(conn, tx, request.Cell, m.Tasks, token);

            if (request.Mode == FlowUpdateMode.UpdateCurrent)
            {
                if (request.NewRun is { } next)
                {
                    await InsertRunAsync(conn, tx, request.Cell, next, token);
                    await MoveCurrentAsync(conn, tx, request.Cell, f.RunId, next, token);
                }
                else
                {
                    await ExecAsync(conn, tx,
                        "UPDATE flow_current SET status = $status, exec_status = $exec, last_write_version = $lwv " +
                        "WHERE cell_no = $cell AND realm_id = $realm AND flow_id = $flow AND run_id = $run;",
                        c =>
                        {
                            AddRunKey(c, request.Cell, f);
                            c.Parameters.AddWithValue("$status", (int)m.Status);
                            c.Parameters.AddWithValue("$exec", m.ExecutionStatus);
                            c.Parameters.AddWithValue("$lwv", m.LastWriteVersion);
                        }, token);
                }
            }
            return FlowWriteOutcome.Committed;
        }, ct);
    }

    public async ValueTask<FlowRecord?> GetAsync(CellId cell, FlowRef flow, CancellationToken ct)
    {
        await using var conn = await db.OpenAsync(ct);
        // Üç okuma tek bir okuma transaction'ında: WAL anlık görüntüsü sayesinde run, parçalar ve gelen kutusu aynı sürümden gelir.
        await using var tx = conn.BeginTransaction(deferred: true);

        string requestId;
        FlowRunStatus status;
        int execStatus;
        DateTimeOffset startTime;
        long version, nextEntry, lastWriteVersion;
        Blob info;
        await using (var select = Command(conn, tx,
            "SELECT create_request_id, status, exec_status, start_time, state_version, next_entry_id, last_write_version, info, info_codec, info_ver " +
            "FROM flow_run WHERE cell_no = $cell AND realm_id = $realm AND flow_id = $flow AND run_id = $run;"))
        {
            AddRunKey(select, cell, flow);
            await using var r = await select.ExecuteReaderAsync(ct);
            if (!await r.ReadAsync(ct))
            {
                return null;
            }
            (requestId, status, execStatus, startTime) =
                (r.GetString(0), (FlowRunStatus)r.GetInt32(1), r.GetInt32(2), DateTimeOffset.FromUnixTimeMilliseconds(r.GetInt64(3)));
            (version, nextEntry, lastWriteVersion, info) = (r.GetInt64(4), r.GetInt64(5), r.GetInt64(6), SqliteBlobs.Read(r, 7));
        }

        var steps = new Dictionary<long, Blob>();
        var alarms = new Dictionary<string, Blob>();
        var links = new Dictionary<long, Blob>();
        var stepInputs = new Dictionary<long, Blob>();
        var nexusOperations = new Dictionary<long, Blob>();
        var callbacks = new Dictionary<long, Blob>();
        await using (var parts = Command(conn, tx,
            "SELECT part_kind, part_key, data, data_codec, data_ver FROM flow_part " +
            "WHERE cell_no = $cell AND realm_id = $realm AND flow_id = $flow AND run_id = $run;"))
        {
            AddRunKey(parts, cell, flow);
            await using var r = await parts.ExecuteReaderAsync(ct);
            while (await r.ReadAsync(ct))
            {
                FlowParts.Add((FlowPartKind)r.GetInt32(0), r.GetString(1), SqliteBlobs.Read(r, 2), steps, alarms, links, stepInputs, nexusOperations, callbacks);
            }
        }

        var inbox = new List<Blob>();
        await using (var select = Command(conn, tx,
            "SELECT data, data_codec, data_ver FROM flow_inbox " +
            "WHERE cell_no = $cell AND realm_id = $realm AND flow_id = $flow AND run_id = $run ORDER BY seq;"))
        {
            AddRunKey(select, cell, flow);
            await using var r = await select.ExecuteReaderAsync(ct);
            while (await r.ReadAsync(ct))
            {
                inbox.Add(SqliteBlobs.Read(r, 0));
            }
        }

        var snapshot = new FlowSnapshot(flow, requestId, status, execStatus, startTime, version, nextEntry, lastWriteVersion, info, steps, alarms, links, [])
        {
            StepInputs = stepInputs,
            NexusOperations = nexusOperations,
            Callbacks = callbacks,
        };
        return new FlowRecord(snapshot, inbox);
    }

    public async ValueTask<IReadOnlyList<FlowRef>> FindStoredAsync(CellId cell, IReadOnlyCollection<FlowRef> flows, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(flows);
        var stored = new List<FlowRef>(flows.Count);
        if (flows.Count == 0)
        {
            return stored;
        }
        await using var conn = await db.OpenAsync(ct);
        foreach (var flow in flows)
        {
            await using var select = Command(conn, null,
                "SELECT 1 FROM flow_run WHERE cell_no = $cell AND realm_id = $realm AND flow_id = $flow AND run_id = $run;");
            AddRunKey(select, cell, flow);
            if (await select.ExecuteScalarAsync(ct) is not null)
            {
                stored.Add(flow);
            }
        }
        return stored;
    }

    public async ValueTask<IReadOnlyList<FlowRunSummary>> ListRunsAsync(CellId cell, FlowRef? after, int limit, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        await using var conn = await db.OpenAsync(ct);
        await using var select = Command(conn, null,
            "SELECT realm_id, flow_id, run_id, state_version, next_entry_id, info, info_codec, info_ver FROM flow_run WHERE cell_no = $cell" +
            (after is null ? "" : " AND (realm_id, flow_id, run_id) > ($realm, $flow, $run)") +
            " ORDER BY realm_id, flow_id, run_id LIMIT $limit;");
        if (after is { } a)
        {
            AddRunKey(select, cell, a);
        }
        else
        {
            select.Parameters.AddWithValue("$cell", cell.Value);
        }
        select.Parameters.AddWithValue("$limit", limit);
        var runs = new List<FlowRunSummary>();
        await using var r = await select.ExecuteReaderAsync(ct);
        while (await r.ReadAsync(ct))
        {
            var flow = new FlowRef(new RealmId(new Guid(r.GetFieldValue<byte[]>(0))), r.GetString(1), new Guid(r.GetFieldValue<byte[]>(2)));
            runs.Add(new FlowRunSummary(flow, r.GetInt64(3), r.GetInt64(4), SqliteBlobs.Read(r, 5)));
        }
        return runs;
    }

    public async ValueTask<CurrentRun?> GetCurrentAsync(CellId cell, RealmId realm, string flowId, CancellationToken ct)
    {
        await using var conn = await db.OpenAsync(ct);
        return await ReadCurrentAsync(conn, null, cell, realm, flowId, ct);
    }

    private static readonly string[] DeleteRunSql =
    [
        "DELETE FROM flow_part WHERE cell_no = $cell AND realm_id = $realm AND flow_id = $flow AND run_id = $run;",
        "DELETE FROM flow_inbox WHERE cell_no = $cell AND realm_id = $realm AND flow_id = $flow AND run_id = $run;",
        "DELETE FROM flow_run WHERE cell_no = $cell AND realm_id = $realm AND flow_id = $flow AND run_id = $run;",
        "DELETE FROM flow_current WHERE cell_no = $cell AND realm_id = $realm AND flow_id = $flow AND run_id = $run;",
    ];

    private const string DeleteJournalNodesSql =
        "DELETE FROM journal_node WHERE (cell_no, tree_id, branch_id, node_no, txn_no) IN " +
        "(SELECT cell_no, tree_id, branch_id, node_no, txn_no FROM journal_node WHERE cell_no = $cell AND tree_id = $tree LIMIT $limit);";

    public ValueTask<(FlowWriteOutcome Outcome, int Deleted)> DeleteRealmRunsAsync(DeleteRealmRunsRequest request, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentOutOfRangeException.ThrowIfLessThan(request.Limit, 1);
        ArgumentOutOfRangeException.ThrowIfLessThan(request.JournalNodeLimit, 1);
        return db.WriteAsync(async (conn, tx, token) =>
        {
            if (!await EpochMatchesAsync(conn, tx, request.Cell, request.Epoch, token))
            {
                return (FlowWriteOutcome.LeaseLost, 0);
            }
            var runs = new List<(FlowRef Flow, byte[] Tree)>();
            await using (var select = Command(conn, tx,
                "SELECT flow_id, run_id, journal_tree_id FROM flow_run WHERE cell_no = $cell AND realm_id = $realm LIMIT $limit;"))
            {
                select.Parameters.AddWithValue("$cell", request.Cell.Value);
                select.Parameters.AddWithValue("$realm", request.Realm.Value.ToByteArray());
                select.Parameters.AddWithValue("$limit", request.Limit);
                await using var r = await select.ExecuteReaderAsync(token);
                while (await r.ReadAsync(token))
                {
                    runs.Add((new FlowRef(request.Realm, r.GetString(0), new Guid(r.GetFieldValue<byte[]>(1))), r.GetFieldValue<byte[]>(2)));
                }
            }
            if (runs.Count == 0)
            {
                return (FlowWriteOutcome.Committed, 0);
            }
            int nodes = 0;
            foreach (var tree in runs.Select(r => r.Tree).DistinctBy(Convert.ToHexString))
            {
                nodes += await ExecCountAsync(conn, tx, DeleteJournalNodesSql, c =>
                {
                    c.Parameters.AddWithValue("$cell", request.Cell.Value);
                    c.Parameters.AddWithValue("$tree", tree);
                    c.Parameters.AddWithValue("$limit", request.JournalNodeLimit - nodes);
                }, token);
                if (nodes >= request.JournalNodeLimit)
                {
                    return (FlowWriteOutcome.Committed, nodes); // ağaçlarda düğüm kalmış olabilir: run'lar sonraki çağrıda
                }
            }
            foreach (var (flow, _) in runs)
            {
                foreach (string sql in DeleteRunSql)
                {
                    await ExecAsync(conn, tx, sql, c => AddRunKey(c, request.Cell, flow), token);
                }
            }
            return (FlowWriteOutcome.Committed, runs.Count + nodes);
        }, ct);
    }

    public ValueTask<FlowWriteOutcome> EnqueueAsync(CellId cell, Epoch epoch, IReadOnlyList<QueuedTask> tasks, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(tasks);
        return db.WriteAsync(async (conn, tx, token) =>
        {
            if (!await EpochMatchesAsync(conn, tx, cell, epoch, token))
            {
                return FlowWriteOutcome.LeaseLost;
            }
            await InsertTasksAsync(conn, tx, cell, tasks, token);
            return FlowWriteOutcome.Committed;
        }, ct);
    }

    public ValueTask<FlowWriteOutcome> DeleteRunAsync(DeleteRunRequest request, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(request);
        return db.WriteAsync(async (conn, tx, token) =>
        {
            if (!await EpochMatchesAsync(conn, tx, request.Cell, request.Epoch, token))
            {
                return FlowWriteOutcome.LeaseLost;
            }
            long? version = await ScalarAsync<long>(conn, tx,
                "SELECT state_version FROM flow_run WHERE cell_no = $cell AND realm_id = $realm AND flow_id = $flow AND run_id = $run;",
                c => AddRunKey(c, request.Cell, request.Flow), token);
            if (version != request.ExpectedStateVersion)
            {
                return FlowWriteOutcome.ConditionFailed;
            }
            foreach (string sql in DeleteRunSql)
            {
                await ExecAsync(conn, tx, sql, c => AddRunKey(c, request.Cell, request.Flow), token);
            }
            await InsertTasksAsync(conn, tx, request.Cell, request.Tasks, token);
            return FlowWriteOutcome.Committed;
        }, ct);
    }

    public ValueTask<int> DeleteJournalTreeAsync(CellId cell, Guid tree, int limit, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        byte[] id = tree.ToByteArray();
        return db.WriteAsync(async (conn, tx, token) =>
        {
            long? used = await ScalarAsync<long>(conn, tx, "SELECT 1 FROM flow_run WHERE cell_no = $cell AND journal_tree_id = $tree LIMIT 1;", c =>
            {
                c.Parameters.AddWithValue("$cell", cell.Value);
                c.Parameters.AddWithValue("$tree", id);
            }, token);
            if (used is not null)
            {
                return 0;
            }
            return await ExecCountAsync(conn, tx, DeleteJournalNodesSql, c =>
            {
                c.Parameters.AddWithValue("$cell", cell.Value);
                c.Parameters.AddWithValue("$tree", id);
                c.Parameters.AddWithValue("$limit", limit);
            }, token);
        }, ct);
    }

    public async ValueTask<JournalTreeScan> ScanOrphanJournalTreesAsync(CellId cell, Guid? after, long writtenBeforeTxn, int limit, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        // Gevşek indeks taraması: birincil anahtarın önekiyle sıradaki ağaca atlanır; en yüksek txn yalnızca kullanılmayan
        // ağaçta sorulur.
        await using var conn = await db.OpenAsync(ct);
        var orphans = new List<Guid>();
        byte[] cursor = (after ?? Guid.Empty).ToByteArray();
        for (int scanned = 0; scanned < limit; scanned++)
        {
            await using var next = Command(conn, null, "SELECT tree_id FROM journal_node WHERE cell_no = $cell AND tree_id > $after ORDER BY tree_id LIMIT 1;");
            next.Parameters.AddWithValue("$cell", cell.Value);
            next.Parameters.AddWithValue("$after", cursor);
            if (await next.ExecuteScalarAsync(ct) is not byte[] tree)
            {
                return new JournalTreeScan(orphans, null);
            }
            cursor = tree;
            await using var check = Command(conn, null,
                "SELECT CASE WHEN EXISTS (SELECT 1 FROM flow_run WHERE cell_no = $cell AND journal_tree_id = $tree) THEN 0 " +
                "ELSE (SELECT max(txn_no) FROM journal_node WHERE cell_no = $cell AND tree_id = $tree) < $before END;");
            check.Parameters.AddWithValue("$cell", cell.Value);
            check.Parameters.AddWithValue("$tree", tree);
            check.Parameters.AddWithValue("$before", writtenBeforeTxn);
            if (await check.ExecuteScalarAsync(ct) is long orphan && orphan != 0)
            {
                orphans.Add(new Guid(tree));
            }
        }
        return new JournalTreeScan(orphans, new Guid(cursor));
    }

    internal static async ValueTask<bool> EpochMatchesAsync(SqliteConnection conn, SqliteTransaction tx, CellId cell, Epoch epoch, CancellationToken ct)
    {
        long? actual = await ScalarAsync<long>(conn, tx, "SELECT epoch FROM cell_lease WHERE cell_no = $cell;",
            c => c.Parameters.AddWithValue("$cell", cell.Value), ct);
        return actual == epoch.Value;
    }

    private static async ValueTask<CurrentRun?> ReadCurrentAsync(SqliteConnection conn, SqliteTransaction? tx, CellId cell, RealmId realm, string flowId, CancellationToken ct)
    {
        await using var select = Command(conn, tx,
            "SELECT run_id, create_request_id, status, exec_status, start_time, last_write_version FROM flow_current " +
            "WHERE cell_no = $cell AND realm_id = $realm AND flow_id = $flow;");
        AddFlowKey(select, cell, realm, flowId);
        await using var r = await select.ExecuteReaderAsync(ct);
        if (!await r.ReadAsync(ct))
        {
            return null;
        }
        return new CurrentRun(new Guid(r.GetFieldValue<byte[]>(0)), r.GetString(1), (FlowRunStatus)r.GetInt32(2), r.GetInt32(3),
            DateTimeOffset.FromUnixTimeMilliseconds(r.GetInt64(4)), r.GetInt64(5));
    }

    /// <summary>BrandNew: current yok (koşul transaction içinde kontrol edildi); düz INSERT, çakışırsa istisna.</summary>
    private static ValueTask InsertCurrentAsync(SqliteConnection conn, SqliteTransaction tx, CellId cell, FlowSnapshot s, CancellationToken ct) =>
        ExecAsync(conn, tx,
            "INSERT INTO flow_current (cell_no, realm_id, flow_id, run_id, create_request_id, status, exec_status, start_time, last_write_version) " +
            "VALUES ($cell, $realm, $flow, $run, $req, $status, $exec, $start, $lwv);",
            c => AddCurrentValues(c, cell, s), ct);

    /// <summary>Current'ı yalnızca hâlâ <paramref name="fromRunId"/>'yi gösteriyorsa yeni run'a taşır; değilse istisna (koşul önceden kontrol edildi).</summary>
    private static async ValueTask MoveCurrentAsync(SqliteConnection conn, SqliteTransaction tx, CellId cell, Guid fromRunId, FlowSnapshot s, CancellationToken ct)
    {
        await using var c = Command(conn, tx,
            "UPDATE flow_current SET run_id = $run, create_request_id = $req, status = $status, exec_status = $exec, start_time = $start, last_write_version = $lwv " +
            "WHERE cell_no = $cell AND realm_id = $realm AND flow_id = $flow AND run_id = $from;");
        AddCurrentValues(c, cell, s);
        c.Parameters.AddWithValue("$from", fromRunId.ToByteArray());
        if (await c.ExecuteNonQueryAsync(ct) != 1)
        {
            throw new InvalidOperationException("Current run changed inside a write transaction.");
        }
    }

    private static void AddCurrentValues(SqliteCommand c, CellId cell, FlowSnapshot s)
    {
        AddRunKey(c, cell, s.Flow);
        c.Parameters.AddWithValue("$req", s.CreateRequestId);
        c.Parameters.AddWithValue("$status", (int)s.Status);
        c.Parameters.AddWithValue("$exec", s.ExecutionStatus);
        c.Parameters.AddWithValue("$start", s.StartTime.ToUnixTimeMilliseconds());
        c.Parameters.AddWithValue("$lwv", s.LastWriteVersion);
    }

    private static async ValueTask InsertRunAsync(SqliteConnection conn, SqliteTransaction tx, CellId cell, FlowSnapshot s, CancellationToken ct)
    {
        await ExecAsync(conn, tx,
            "INSERT INTO flow_run (cell_no, realm_id, flow_id, run_id, create_request_id, status, exec_status, start_time, state_version, next_entry_id, last_write_version, info, info_codec, info_ver, journal_tree_id) " +
            "VALUES ($cell, $realm, $flow, $run, $req, $status, $exec, $start, $version, $next, $lwv, $data, $codec, $ver, $tree);",
            c =>
            {
                AddRunKey(c, cell, s.Flow);
                c.Parameters.AddWithValue("$req", s.CreateRequestId);
                c.Parameters.AddWithValue("$status", (int)s.Status);
                c.Parameters.AddWithValue("$exec", s.ExecutionStatus);
                c.Parameters.AddWithValue("$start", s.StartTime.ToUnixTimeMilliseconds());
                c.Parameters.AddWithValue("$version", s.StateVersion);
                c.Parameters.AddWithValue("$next", s.NextEntryId);
                c.Parameters.AddWithValue("$lwv", s.LastWriteVersion);
                c.Parameters.AddWithValue("$tree", s.JournalTreeId.ToByteArray());
                SqliteBlobs.Add(c, s.Info);
            }, ct);
        foreach (var (kind, key, data) in FlowParts.All(s))
        {
            await UpsertPartAsync(conn, tx, cell, s.Flow, kind, key, data, ct);
        }
        await InsertTasksAsync(conn, tx, cell, s.Tasks, ct);
    }

    private static ValueTask UpsertPartAsync(SqliteConnection conn, SqliteTransaction tx, CellId cell, FlowRef f, FlowPartKind kind, string key, Blob data, CancellationToken ct) =>
        ExecAsync(conn, tx,
            "INSERT INTO flow_part (cell_no, realm_id, flow_id, run_id, part_kind, part_key, data, data_codec, data_ver) " +
            "VALUES ($cell, $realm, $flow, $run, $kind, $key, $data, $codec, $ver) " +
            "ON CONFLICT (cell_no, realm_id, flow_id, run_id, part_kind, part_key) DO UPDATE SET " +
            "data = excluded.data, data_codec = excluded.data_codec, data_ver = excluded.data_ver;",
            c =>
            {
                AddRunKey(c, cell, f);
                c.Parameters.AddWithValue("$kind", (int)kind);
                c.Parameters.AddWithValue("$key", key);
                SqliteBlobs.Add(c, data);
            }, ct);

    internal static async ValueTask InsertTasksAsync(SqliteConnection conn, SqliteTransaction tx, CellId cell, IReadOnlyList<QueuedTask> tasks, CancellationToken ct)
    {
        foreach (var task in tasks)
        {
            await ExecAsync(conn, tx,
                "INSERT INTO cell_queue (cell_no, queue_kind, fire_at, task_no, payload, payload_codec, payload_ver) " +
                "VALUES ($cell, $kind, $fire, $task, $data, $codec, $ver);",
                c =>
                {
                    c.Parameters.AddWithValue("$cell", cell.Value);
                    c.Parameters.AddWithValue("$kind", (int)task.Kind);
                    c.Parameters.AddWithValue("$fire", task.Key.FireAtTicks);
                    c.Parameters.AddWithValue("$task", task.Key.TaskId);
                    SqliteBlobs.Add(c, task.Payload);
                }, ct);
        }
    }

    private static void AddFlowKey(SqliteCommand c, CellId cell, RealmId realm, string flowId)
    {
        c.Parameters.AddWithValue("$cell", cell.Value);
        c.Parameters.AddWithValue("$realm", realm.Value.ToByteArray());
        c.Parameters.AddWithValue("$flow", flowId);
    }

    private static void AddRunKey(SqliteCommand c, CellId cell, FlowRef f)
    {
        AddFlowKey(c, cell, f.Realm, f.FlowId);
        c.Parameters.AddWithValue("$run", f.RunId.ToByteArray());
    }

    private static SqliteCommand Command(SqliteConnection conn, SqliteTransaction? tx, string sql)
    {
        var c = conn.CreateCommand();
        c.Transaction = tx;
        c.CommandText = sql;
        return c;
    }

    private static async ValueTask ExecAsync(SqliteConnection conn, SqliteTransaction tx, string sql, Action<SqliteCommand> bind, CancellationToken ct)
    {
        await using var c = Command(conn, tx, sql);
        bind(c);
        await c.ExecuteNonQueryAsync(ct);
    }

    private static async ValueTask<int> ExecCountAsync(SqliteConnection conn, SqliteTransaction tx, string sql, Action<SqliteCommand> bind, CancellationToken ct)
    {
        await using var c = Command(conn, tx, sql);
        bind(c);
        return await c.ExecuteNonQueryAsync(ct);
    }

    private static async ValueTask<T?> ScalarAsync<T>(SqliteConnection conn, SqliteTransaction tx, string sql, Action<SqliteCommand> bind, CancellationToken ct)
        where T : struct
    {
        await using var c = Command(conn, tx, sql);
        bind(c);
        object? value = await c.ExecuteScalarAsync(ct);
        return value is null or DBNull ? null : (T)Convert.ChangeType(value, typeof(T), System.Globalization.CultureInfo.InvariantCulture);
    }
}

/// <summary>Blob kolonlarının ($data, $codec, $ver) yazılıp okunması.</summary>
internal static class SqliteBlobs
{
    public static void Add(SqliteCommand command, Blob blob)
    {
        // SQLite sürücüsü byte[] ister; segment tam bir dizi ise kopyalamadan geçer.
        byte[] bytes = System.Runtime.InteropServices.MemoryMarshal.TryGetArray(blob.Data, out var segment)
            && segment.Offset == 0 && segment.Count == segment.Array!.Length
                ? segment.Array
                : blob.Data.ToArray();
        command.Parameters.AddWithValue("$data", bytes);
        command.Parameters.AddWithValue("$codec", (int)blob.Format.Codec);
        command.Parameters.AddWithValue("$ver", (int)blob.Format.Version);
    }

    public static Blob Read(SqliteDataReader r, int dataOrdinal) =>
        new(r.GetFieldValue<byte[]>(dataOrdinal), new BlobFormat((byte)r.GetInt32(dataOrdinal + 1), (ushort)r.GetInt32(dataOrdinal + 2)));
}
