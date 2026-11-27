using Npgsql;
using NpgsqlTypes;
using Seyir.Core;
using Seyir.Core.Ports;

namespace Seyir.Persistence.Postgres;

/// <summary>
/// IFlowStore'un PostgreSQL uygulaması. Her yazı tek transaction'dır:
/// 1. cell satırı <c>FOR SHARE</c> ile okunur ve epoch kontrol edilir (kural 8: cell satırı her yazıda güncellenmez;
///    kira değişimi <c>UPDATE</c> ile bu paylaşımlı kilidi bekler, böylece eski sahibin yazısı ya önce biter ya da reddedilir),
/// 2. run ve current satırları <c>FOR UPDATE</c> ile kilitlenip koşullar kontrol edilir,
/// 3. bütün yazılar tek bir <see cref="NpgsqlBatch"/> olarak tek gidiş-dönüşte gönderilir.
/// Commit'in sonucu bilinemezse <see cref="CommitOutcomeUnknownException"/>.
/// </summary>
public sealed class PostgresFlowStore(NpgsqlDataSource db) : IFlowStore
{
    private const string UniqueViolation = "23505";

    public async ValueTask<CreateFlowResult> CreateAsync(CreateFlowRequest request, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(request);
        var s = request.Snapshot;
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);

        if (!await EpochMatchesAsync(conn, tx, request.Cell, request.Epoch, ct))
        {
            return CreateFlowResult.LeaseLost;
        }
        var current = await ReadCurrentAsync(conn, tx, request.Cell, s.Flow.Realm, s.Flow.FlowId, forUpdate: true, ct);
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

        await using var batch = new NpgsqlBatch(conn, tx);
        AddWriteCurrent(batch, request.Cell, s);
        AddInsertRun(batch, request.Cell, s);
        try
        {
            await batch.ExecuteNonQueryAsync(ct);
        }
        catch (PostgresException ex) when (ex.SqlState == UniqueViolation)
        {
            // BrandNew yarışı: aynı anda başka bir yazı current'ı oluşturdu (FOR UPDATE yokken satır kilitlenemez).
            await tx.RollbackAsync(ct);
            var winner = await ReadCurrentAsync(conn, null, request.Cell, s.Flow.Realm, s.Flow.FlowId, forUpdate: false, ct);
            return new CreateFlowResult(FlowWriteOutcome.ConditionFailed, winner);
        }
        await CommitAsync(tx, ct);
        return CreateFlowResult.Committed;
    }

    public async ValueTask<FlowWriteOutcome> UpdateAsync(UpdateFlowRequest request, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(request);
        if (request.NewRun is not null && request.Mode != FlowUpdateMode.UpdateCurrent)
        {
            throw new ArgumentException("A new run can only be created together with UpdateCurrent.", nameof(request));
        }
        var m = request.Mutation;
        var f = m.Flow;

        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);

        if (!await EpochMatchesAsync(conn, tx, request.Cell, request.Epoch, ct))
        {
            return FlowWriteOutcome.LeaseLost;
        }

        long? version;
        await using (var select = new NpgsqlCommand(
            "SELECT state_version FROM flow_run WHERE cell_no = $1 AND realm_id = $2 AND flow_id = $3 AND run_id = $4 FOR UPDATE", conn, tx))
        {
            AddRunKey(select.Parameters, request.Cell, f);
            version = await select.ExecuteScalarAsync(ct) as long?;
        }
        if (version != m.ExpectedStateVersion)
        {
            return FlowWriteOutcome.ConditionFailed;
        }

        var current = await ReadCurrentAsync(conn, tx, request.Cell, f.Realm, f.FlowId, forUpdate: true, ct);
        bool isCurrent = current is not null && current.RunId == f.RunId;
        if (isCurrent != (request.Mode == FlowUpdateMode.UpdateCurrent))
        {
            return FlowWriteOutcome.ConditionFailed;
        }

        await using var batch = new NpgsqlBatch(conn, tx);
        var update = Add(batch,
            "UPDATE flow_run SET status = $5, state_version = $6, next_entry_id = $7, last_write_version = $8, info = $9, info_codec = $10, info_ver = $11 " +
            "WHERE cell_no = $1 AND realm_id = $2 AND flow_id = $3 AND run_id = $4");
        AddRunKey(update.Parameters, request.Cell, f);
        update.Parameters.Add(new NpgsqlParameter<short> { TypedValue = (short)m.Status });
        update.Parameters.Add(new NpgsqlParameter<long> { TypedValue = m.ExpectedStateVersion + 1 });
        update.Parameters.Add(new NpgsqlParameter<long> { TypedValue = m.NextEntryId });
        update.Parameters.Add(new NpgsqlParameter<long> { TypedValue = m.LastWriteVersion });
        AddBlob(update.Parameters, m.Info);

        foreach (var (kind, key) in FlowParts.Deletes(m))
        {
            var delete = Add(batch, "DELETE FROM flow_part WHERE cell_no = $1 AND realm_id = $2 AND flow_id = $3 AND run_id = $4 AND part_kind = $5 AND part_key = $6");
            AddRunKey(delete.Parameters, request.Cell, f);
            delete.Parameters.Add(new NpgsqlParameter<short> { TypedValue = (short)kind });
            delete.Parameters.Add(new NpgsqlParameter<string> { TypedValue = key });
        }
        foreach (var (kind, key, data) in FlowParts.Upserts(m))
        {
            AddUpsertPart(batch, request.Cell, f, kind, key, data);
        }

        if (m.ClearInbox)
        {
            var clear = Add(batch, "DELETE FROM flow_inbox WHERE cell_no = $1 AND realm_id = $2 AND flow_id = $3 AND run_id = $4");
            AddRunKey(clear.Parameters, request.Cell, f);
        }
        if (m.AppendInbox is { } inbox)
        {
            // Ekleme: mevcut kayıtlara dokunmadan bir sonraki sıra numarasıyla (run satırı FOR UPDATE ile kilitli; yarış yok).
            var append = Add(batch,
                "INSERT INTO flow_inbox (cell_no, realm_id, flow_id, run_id, seq, data, data_codec, data_ver) " +
                "SELECT $1, $2, $3, $4, COALESCE(MAX(seq), 0) + 1, $5, $6, $7 FROM flow_inbox " +
                "WHERE cell_no = $1 AND realm_id = $2 AND flow_id = $3 AND run_id = $4");
            AddRunKey(append.Parameters, request.Cell, f);
            AddBlob(append.Parameters, inbox);
        }

        AddInsertTasks(batch, request.Cell, m.Tasks);

        if (request.Mode == FlowUpdateMode.UpdateCurrent)
        {
            if (request.NewRun is { } next)
            {
                AddInsertRun(batch, request.Cell, next);
                AddWriteCurrent(batch, request.Cell, next);
            }
            else
            {
                var cur = Add(batch, "UPDATE flow_current SET status = $4, last_write_version = $5 WHERE cell_no = $1 AND realm_id = $2 AND flow_id = $3");
                AddFlowKey(cur.Parameters, request.Cell, f.Realm, f.FlowId);
                cur.Parameters.Add(new NpgsqlParameter<short> { TypedValue = (short)m.Status });
                cur.Parameters.Add(new NpgsqlParameter<long> { TypedValue = m.LastWriteVersion });
            }
        }

        await batch.ExecuteNonQueryAsync(ct);
        await CommitAsync(tx, ct);
        return FlowWriteOutcome.Committed;
    }

    public async ValueTask<FlowRecord?> GetAsync(CellId cell, FlowRef flow, CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        // Tek gidiş-dönüş: run, parçalar ve gelen kutusu bir batch'te.
        await using var batch = new NpgsqlBatch(conn);
        var run = Add(batch,
            "SELECT create_request_id, status, state_version, next_entry_id, last_write_version, info, info_codec, info_ver " +
            "FROM flow_run WHERE cell_no = $1 AND realm_id = $2 AND flow_id = $3 AND run_id = $4");
        AddRunKey(run.Parameters, cell, flow);
        var parts = Add(batch,
            "SELECT part_kind, part_key, data, data_codec, data_ver FROM flow_part WHERE cell_no = $1 AND realm_id = $2 AND flow_id = $3 AND run_id = $4");
        AddRunKey(parts.Parameters, cell, flow);
        var inboxCmd = Add(batch,
            "SELECT data, data_codec, data_ver FROM flow_inbox WHERE cell_no = $1 AND realm_id = $2 AND flow_id = $3 AND run_id = $4 ORDER BY seq");
        AddRunKey(inboxCmd.Parameters, cell, flow);

        await using var r = await batch.ExecuteReaderAsync(ct);
        if (!await r.ReadAsync(ct))
        {
            return null;
        }
        var (requestId, status, version, nextEntry, lastWriteVersion, info) =
            (r.GetString(0), (FlowRunStatus)r.GetInt16(1), r.GetInt64(2), r.GetInt64(3), r.GetInt64(4), ReadBlob(r, 5));

        var steps = new Dictionary<long, Blob>();
        var alarms = new Dictionary<string, Blob>();
        var subflows = new Dictionary<long, Blob>();
        await r.NextResultAsync(ct);
        while (await r.ReadAsync(ct))
        {
            FlowParts.Add((FlowPartKind)r.GetInt16(0), r.GetString(1), ReadBlob(r, 2), steps, alarms, subflows);
        }

        var inbox = new List<Blob>();
        await r.NextResultAsync(ct);
        while (await r.ReadAsync(ct))
        {
            inbox.Add(ReadBlob(r, 0));
        }

        var snapshot = new FlowSnapshot(flow, requestId, status, version, nextEntry, lastWriteVersion, info, steps, alarms, subflows, []);
        return new FlowRecord(snapshot, inbox);
    }

    public async ValueTask<CurrentRun?> GetCurrentAsync(CellId cell, RealmId realm, string flowId, CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        return await ReadCurrentAsync(conn, null, cell, realm, flowId, forUpdate: false, ct);
    }

    private static async ValueTask<bool> EpochMatchesAsync(NpgsqlConnection conn, NpgsqlTransaction tx, CellId cell, Epoch epoch, CancellationToken ct)
    {
        await using var select = new NpgsqlCommand("SELECT epoch FROM cell_lease WHERE cell_no = $1 FOR SHARE", conn, tx);
        select.Parameters.Add(new NpgsqlParameter<int> { TypedValue = cell.Value });
        return await select.ExecuteScalarAsync(ct) is long actual && actual == epoch.Value;
    }

    private static async ValueTask<CurrentRun?> ReadCurrentAsync(
        NpgsqlConnection conn, NpgsqlTransaction? tx, CellId cell, RealmId realm, string flowId, bool forUpdate, CancellationToken ct)
    {
        await using var select = new NpgsqlCommand(
            "SELECT run_id, create_request_id, status, last_write_version FROM flow_current WHERE cell_no = $1 AND realm_id = $2 AND flow_id = $3"
            + (forUpdate ? " FOR UPDATE" : ""), conn, tx);
        AddFlowKey(select.Parameters, cell, realm, flowId);
        await using var r = await select.ExecuteReaderAsync(ct);
        return await r.ReadAsync(ct)
            ? new CurrentRun(r.GetGuid(0), r.GetString(1), (FlowRunStatus)r.GetInt16(2), r.GetInt64(3))
            : null;
    }

    private static async ValueTask CommitAsync(NpgsqlTransaction tx, CancellationToken ct)
    {
        try
        {
            await tx.CommitAsync(ct);
        }
        catch (Exception ex) when (PostgresErrors.IsOutcomeUnknown(ex))
        {
            throw new CommitOutcomeUnknownException("PostgreSQL commit outcome unknown.", ex);
        }
    }

    private static void AddWriteCurrent(NpgsqlBatch batch, CellId cell, FlowSnapshot s)
    {
        var c = Add(batch,
            "INSERT INTO flow_current (cell_no, realm_id, flow_id, run_id, create_request_id, status, last_write_version) VALUES ($1, $2, $3, $4, $5, $6, $7) " +
            "ON CONFLICT (cell_no, realm_id, flow_id) DO UPDATE SET run_id = excluded.run_id, create_request_id = excluded.create_request_id, " +
            "status = excluded.status, last_write_version = excluded.last_write_version");
        AddRunKey(c.Parameters, cell, s.Flow);
        c.Parameters.Add(new NpgsqlParameter<string> { TypedValue = s.CreateRequestId });
        c.Parameters.Add(new NpgsqlParameter<short> { TypedValue = (short)s.Status });
        c.Parameters.Add(new NpgsqlParameter<long> { TypedValue = s.LastWriteVersion });
    }

    private static void AddInsertRun(NpgsqlBatch batch, CellId cell, FlowSnapshot s)
    {
        var c = Add(batch,
            "INSERT INTO flow_run (cell_no, realm_id, flow_id, run_id, create_request_id, status, state_version, next_entry_id, last_write_version, info, info_codec, info_ver) " +
            "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)");
        AddRunKey(c.Parameters, cell, s.Flow);
        c.Parameters.Add(new NpgsqlParameter<string> { TypedValue = s.CreateRequestId });
        c.Parameters.Add(new NpgsqlParameter<short> { TypedValue = (short)s.Status });
        c.Parameters.Add(new NpgsqlParameter<long> { TypedValue = s.StateVersion });
        c.Parameters.Add(new NpgsqlParameter<long> { TypedValue = s.NextEntryId });
        c.Parameters.Add(new NpgsqlParameter<long> { TypedValue = s.LastWriteVersion });
        AddBlob(c.Parameters, s.Info);
        foreach (var (kind, key, data) in FlowParts.All(s))
        {
            AddUpsertPart(batch, cell, s.Flow, kind, key, data);
        }
        AddInsertTasks(batch, cell, s.Tasks);
    }

    private static void AddUpsertPart(NpgsqlBatch batch, CellId cell, FlowRef f, FlowPartKind kind, string key, Blob data)
    {
        var c = Add(batch,
            "INSERT INTO flow_part (cell_no, realm_id, flow_id, run_id, part_kind, part_key, data, data_codec, data_ver) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) " +
            "ON CONFLICT (cell_no, realm_id, flow_id, run_id, part_kind, part_key) DO UPDATE SET data = excluded.data, data_codec = excluded.data_codec, data_ver = excluded.data_ver");
        AddRunKey(c.Parameters, cell, f);
        c.Parameters.Add(new NpgsqlParameter<short> { TypedValue = (short)kind });
        c.Parameters.Add(new NpgsqlParameter<string> { TypedValue = key });
        AddBlob(c.Parameters, data);
    }

    private static void AddInsertTasks(NpgsqlBatch batch, CellId cell, IReadOnlyList<QueuedTask> tasks)
    {
        foreach (var task in tasks)
        {
            var c = Add(batch,
                "INSERT INTO cell_queue (cell_no, queue_kind, fire_at, task_no, payload, payload_codec, payload_ver) VALUES ($1, $2, $3, $4, $5, $6, $7)");
            c.Parameters.Add(new NpgsqlParameter<int> { TypedValue = cell.Value });
            c.Parameters.Add(new NpgsqlParameter<short> { TypedValue = (short)task.Kind });
            c.Parameters.Add(new NpgsqlParameter<long> { TypedValue = task.Key.FireAtTicks });
            c.Parameters.Add(new NpgsqlParameter<long> { TypedValue = task.Key.TaskId });
            AddBlob(c.Parameters, task.Payload);
        }
    }

    private static NpgsqlBatchCommand Add(NpgsqlBatch batch, string sql)
    {
        var command = new NpgsqlBatchCommand(sql);
        batch.BatchCommands.Add(command);
        return command;
    }

    private static void AddFlowKey(NpgsqlParameterCollection p, CellId cell, RealmId realm, string flowId)
    {
        p.Add(new NpgsqlParameter<int> { TypedValue = cell.Value });
        p.Add(new NpgsqlParameter<Guid> { TypedValue = realm.Value });
        p.Add(new NpgsqlParameter<string> { TypedValue = flowId });
    }

    private static void AddRunKey(NpgsqlParameterCollection p, CellId cell, FlowRef f)
    {
        AddFlowKey(p, cell, f.Realm, f.FlowId);
        p.Add(new NpgsqlParameter<Guid> { TypedValue = f.RunId });
    }

    internal static void AddBlob(NpgsqlParameterCollection p, Blob blob)
    {
        p.Add(new NpgsqlParameter<ReadOnlyMemory<byte>> { TypedValue = blob.Data, NpgsqlDbType = NpgsqlDbType.Bytea });
        p.Add(new NpgsqlParameter<short> { TypedValue = blob.Format.Codec });
        p.Add(new NpgsqlParameter<int> { TypedValue = blob.Format.Version });
    }

    internal static Blob ReadBlob(NpgsqlDataReader r, int ordinal) =>
        new(r.GetFieldValue<byte[]>(ordinal), new BlobFormat((byte)r.GetInt16(ordinal + 1), (ushort)r.GetInt32(ordinal + 2)));
}
