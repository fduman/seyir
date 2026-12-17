using Npgsql;
using NpgsqlTypes;
using Seyir.Core;
using Seyir.Core.Ports;

namespace Seyir.Persistence.Postgres;

/// <summary>
/// IFlowStore'un PostgreSQL uygulaması. Her yazı tek transaction'dır (kural 8). Koşul okumaları: cell satırı
/// <c>FOR SHARE</c> (her yazıda güncellenmez; kira değişimi bu paylaşımlı kilidi bekler), current satırı <c>FOR UPDATE</c>.
/// Güncellemede run satırının denetimi sürüm koşullu güncellemenin kendisidir (ayrı kilitli okuma yok); oluşturma ve silme
/// yollarında run satırı <c>FOR UPDATE</c> ile okunur. Güncelleme ve oluşturma iki gidiş-dönüştür: koşullar ve yazılar tek batch'te (koşul tutmazsa
/// ROLLBACK), sonra commit. Yazının journal düğümleri (<see cref="CreateFlowRequest.Journal"/>,
/// <see cref="UpdateFlowRequest.Journal"/>) yazılar batch'inde, koşulların ardından gider: yazı başına tek commit (tek WAL
/// fsync'i). Commit'in sonucu bilinemezse <see cref="CommitOutcomeUnknownException"/>.
/// Current işaretçisi asla koşulsuz yazılmaz: BrandNew'de <c>INSERT ... ON CONFLICT DO NOTHING</c> ilk yazıdır ve etkilenen
/// satır yoksa yarışı başka bir yazı kazanmıştır; taşımada <c>UPDATE ... WHERE run_id = önceki</c> tek satırı değiştirmelidir.
/// </summary>
public sealed class PostgresFlowStore(NpgsqlDataSource db) : IFlowStore
{
    public async ValueTask<CreateFlowResult> CreateAsync(CreateFlowRequest request, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(request);
        request.Validate();
        var s = request.Snapshot;
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);

        // 1. gidiş-dönüş: denetimler ve bütün yazılar tek batch'te (UpdateAsync gibi). Denetimler önce çalışır: epoch
        // FOR SHARE; BrandNew'de current'ın şartlı eklenmesi (INSERT ... ON CONFLICT DO NOTHING, etkilenen satır yoksa
        // yarışı başka bir yazı kazanmıştır), ReplaceClosed'da current FOR UPDATE. Denetim tutmazsa yazılar geri alınır
        // (ROLLBACK), yani anlam ayrı gidiş-dönüşlerle aynıdır. Bir yazı hata verirse (ör. sonucu belirsiz bir yazının
        // tekrarında run zaten var) denetim sonuçları önceden okunmuştur ve sonuç onlara göre verilir.
        await using var batch = new NpgsqlBatch(conn, tx);
        AddEpochCheck(batch, request.Cell);
        if (request.Mode == FlowCreateMode.BrandNew)
        {
            AddInsertCurrent(batch, request.Cell, s);
        }
        else
        {
            AddSelectCurrent(batch, request.Cell, s.Flow.Realm, s.Flow.FlowId, forUpdate: true);
        }
        var journal = PostgresJournalWrites.AddInserts(batch, request.Journal);
        if (request.Mode == FlowCreateMode.ReplaceClosed)
        {
            AddMoveCurrent(batch, request.Cell, request.PreviousRunId!.Value, s);
        }
        AddInsertRun(batch, request.Cell, s);

        long? epoch = null;
        CurrentRun? current = null;
        bool inserted = false, checksRead = false;
        FlowWriteOutcome Decide()
        {
            if (epoch != request.Epoch.Value)
            {
                return FlowWriteOutcome.LeaseLost;
            }
            bool holds = request.Mode == FlowCreateMode.BrandNew
                ? inserted
                : current is { Status: FlowRunStatus.Closed } && current.RunId == request.PreviousRunId;
            return holds ? FlowWriteOutcome.Committed : FlowWriteOutcome.ConditionFailed;
        }
        try
        {
            await using var r = await batch.ExecuteReaderAsync(ct);
            epoch = await r.ReadAsync(ct) ? r.GetInt64(0) : null;
            await r.NextResultAsync(ct);
            if (request.Mode == FlowCreateMode.BrandNew)
            {
                inserted = await r.ReadAsync(ct); // RETURNING: satır eklendiyse bir sonuç satırı
            }
            else
            {
                current = await ReadCurrentRowAsync(r, ct);
            }
            checksRead = true;
            while (await r.NextResultAsync(ct))
            {
                // yazıların sonuçları: hata varsa burada atılır
            }
        }
        catch (PostgresException) when (checksRead && Decide() != FlowWriteOutcome.Committed)
        {
            // Denetim zaten tutmuyordu: yazının hatası bunun sonucu (ör. run zaten yazılmış). Geri alınır.
        }

        var outcome = Decide();
        if (outcome != FlowWriteOutcome.Committed)
        {
            await RollbackAsync(tx);
            if (outcome == FlowWriteOutcome.LeaseLost)
            {
                return CreateFlowResult.LeaseLost;
            }
            // Koşul hatasında gerçek current döner (dedup ve ID politikaları için); BrandNew'de ayrıca okunur.
            return new CreateFlowResult(FlowWriteOutcome.ConditionFailed, request.Mode == FlowCreateMode.BrandNew
                ? await ReadCurrentAsync(conn, null, request.Cell, s.Flow.Realm, s.Flow.FlowId, forUpdate: false, ct)
                : current);
        }
        await CheckJournalAsync(conn, tx, request.Journal, journal, ct);
        // 2. gidiş-dönüş: commit.
        await CommitAsync(tx, ct);
        return CreateFlowResult.Committed;
    }

    public async ValueTask<FlowWriteOutcome> UpdateAsync(UpdateFlowRequest request, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(request);
        request.Validate();
        var m = request.Mutation;
        var f = m.Flow;

        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);

        // 1. gidiş-dönüş: denetimler ve bütün yazılar tek batch'te. Denetimler önce çalışır ve satırları kilitler (epoch
        // FOR SHARE, run ve current FOR UPDATE); yazılar onların ardından, aynı transaction'da. Denetim tutmazsa yazılar
        // geri alınır (ROLLBACK), yani anlam ayrı gidiş-dönüşlerle aynıdır. Bir yazı hata verirse (ör. sonucu belirsiz
        // bir yazının tekrarında ardıl run zaten var) denetim sonuçları önceden okunmuştur ve sonuç onlara göre verilir.
        // Run denetimi koşullu güncellemenin kendisidir: sürüm koşuluyla güncellenen satır yoksa run yok ya da sürümü başka.
        // Ayrı bir kilitli okuma (SELECT ... FOR UPDATE) yapılmaz: güncelleme satırı commit'e kadar zaten kilitler, kilit
        // sırası (kira, run, current) aynı kalır; yazı başına bir ifade ve bir satır kilidi WAL kaydı (Heap/LOCK) eksilir.
        await using var batch = new NpgsqlBatch(conn, tx);
        AddEpochCheck(batch, request.Cell);
        AddUpdateRun(batch, request);
        AddSelectCurrent(batch, request.Cell, f.Realm, f.FlowId, forUpdate: true);
        var resetBase = request.NewRunBase is { } b && b != f ? b : (FlowRef?)null;
        if (resetBase is { } rb)
        {
            // Reset'in tabanı: satır kilitlenir, silme bu transaction bitene kadar bekler.
            var baseRow = Add(batch, "SELECT 1 FROM flow_run WHERE cell_no = $1 AND realm_id = $2 AND flow_id = $3 AND run_id = $4 FOR SHARE");
            AddRunKey(baseRow.Parameters, request.Cell, rb);
        }
        var journal = PostgresJournalWrites.AddInserts(batch, request.Journal);
        AddUpdateWrites(batch, request);

        long? epoch = null;
        CurrentRun? current = null;
        bool runUpdated = false, baseMissing = false, checksRead = false;
        FlowWriteOutcome Decide()
        {
            if (epoch != request.Epoch.Value)
            {
                return FlowWriteOutcome.LeaseLost;
            }
            bool isCurrent = current is not null && current.RunId == f.RunId;
            return !runUpdated || isCurrent != (request.Mode == FlowUpdateMode.UpdateCurrent) || baseMissing
                ? FlowWriteOutcome.ConditionFailed
                : FlowWriteOutcome.Committed;
        }
        try
        {
            await using var r = await batch.ExecuteReaderAsync(ct);
            epoch = await r.ReadAsync(ct) ? r.GetInt64(0) : null;
            await r.NextResultAsync(ct);
            runUpdated = await r.ReadAsync(ct); // RETURNING: satır güncellendiyse bir satır
            await r.NextResultAsync(ct);
            current = await ReadCurrentRowAsync(r, ct);
            if (resetBase is not null)
            {
                await r.NextResultAsync(ct);
                baseMissing = !await r.ReadAsync(ct);
            }
            checksRead = true;
            while (await r.NextResultAsync(ct))
            {
                // yazıların sonuçları: hata varsa burada atılır
            }
        }
        catch (PostgresException) when (checksRead && Decide() != FlowWriteOutcome.Committed)
        {
            // Denetim zaten tutmuyordu: yazının hatası bunun sonucu (ör. ardıl run zaten yazılmış). Geri alınır.
        }

        var outcome = Decide();
        if (outcome != FlowWriteOutcome.Committed)
        {
            await RollbackAsync(tx);
            return outcome;
        }
        await CheckJournalAsync(conn, tx, request.Journal, journal, ct);
        if (KeepsCurrentStatus(request) && current is { } row
            && (row.Status, row.ExecutionStatus, row.LastWriteVersion) != (m.Status, m.ExecutionStatus, m.LastWriteVersion))
        {
            // Beklenmeyen (bugün olmayan) durum: run sürüyor ama current satırındaki özet farklı. Satır kilitli; aynı transaction'da düzeltilir.
            await using var fix = new NpgsqlBatch(conn, tx);
            AddUpdateCurrent(fix, request.Cell, m);
            await fix.ExecuteNonQueryAsync(ct);
        }
        // 2. gidiş-dönüş: commit.
        await CommitAsync(tx, ct);
        return FlowWriteOutcome.Committed;
    }

    /// <summary>
    /// Run satırının sürüm koşullu güncellemesi; denetim olarak kullanılır (<c>RETURNING</c>: güncellendiyse bir satır döner).
    /// Kararı istemci verir (koşul tutmazsa ROLLBACK); sürüm koşulu eski sürüme yazılmasını ayrıca engeller.
    /// </summary>
    private static void AddUpdateRun(NpgsqlBatch batch, UpdateFlowRequest request)
    {
        var m = request.Mutation;
        var update = Add(batch,
            "UPDATE flow_run SET status = $5, exec_status = $6, state_version = $7, next_entry_id = $8, last_write_version = $9, info = $10, info_codec = $11, info_ver = $12 " +
            "WHERE cell_no = $1 AND realm_id = $2 AND flow_id = $3 AND run_id = $4 AND state_version = $13 RETURNING 1");
        AddRunKey(update.Parameters, request.Cell, m.Flow);
        update.Parameters.Add(new NpgsqlParameter<short> { TypedValue = (short)m.Status });
        update.Parameters.Add(new NpgsqlParameter<short> { TypedValue = (short)m.ExecutionStatus });
        update.Parameters.Add(new NpgsqlParameter<long> { TypedValue = m.ExpectedStateVersion + 1 });
        update.Parameters.Add(new NpgsqlParameter<long> { TypedValue = m.NextEntryId });
        update.Parameters.Add(new NpgsqlParameter<long> { TypedValue = m.LastWriteVersion });
        AddBlob(update.Parameters, m.Info);
        update.Parameters.Add(new NpgsqlParameter<long> { TypedValue = m.ExpectedStateVersion });
    }

    /// <summary>
    /// Süren run'ın yazısı current satırını değiştirmez (durum kapanışta, run taşımada değişir): güncelleme batch'e konmaz,
    /// denetimde okunan satırla karşılaştırılır (<see cref="UpdateAsync"/>). Yazıların çoğu böyledir.
    /// </summary>
    private static bool KeepsCurrentStatus(UpdateFlowRequest request) =>
        request is { Mode: FlowUpdateMode.UpdateCurrent, NewRun: null, Mutation.Status: FlowRunStatus.Running };

    private static void AddUpdateCurrent(NpgsqlBatch batch, CellId cell, FlowMutation m)
    {
        var cur = Add(batch,
            "UPDATE flow_current SET status = $5, exec_status = $6, last_write_version = $7 WHERE cell_no = $1 AND realm_id = $2 AND flow_id = $3 AND run_id = $4 " +
            "AND (status, exec_status, last_write_version) IS DISTINCT FROM ($5, $6, $7)");
        AddRunKey(cur.Parameters, cell, m.Flow);
        cur.Parameters.Add(new NpgsqlParameter<short> { TypedValue = (short)m.Status });
        cur.Parameters.Add(new NpgsqlParameter<short> { TypedValue = (short)m.ExecutionStatus });
        cur.Parameters.Add(new NpgsqlParameter<long> { TypedValue = m.LastWriteVersion });
    }

    /// <summary>Bir güncellemenin run satırı dışındaki yazıları (denetimlerin ardından aynı batch'te).</summary>
    private static void AddUpdateWrites(NpgsqlBatch batch, UpdateFlowRequest request)
    {
        var m = request.Mutation;
        var f = m.Flow;

        var partDeletes = FlowParts.Deletes(m).ToArray();
        if (partDeletes.Length > 0 || m.ClearInbox || m.AppendInbox is not null)
        {
            AddIndexOnly(batch);
        }
        foreach (var (kind, key) in partDeletes)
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
            // Ekleme: mevcut kayıtlara dokunmadan bir sonraki sıra numarasıyla (run satırı denetimdeki güncellemeyle kilitli; yarış yok).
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
                AddMoveCurrent(batch, request.Cell, f.RunId, next);
            }
            else if (!KeepsCurrentStatus(request))
            {
                AddUpdateCurrent(batch, request.Cell, m);
            }
        }
    }

    public async ValueTask<FlowRecord?> GetAsync(CellId cell, FlowRef flow, CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        // REPEATABLE READ: üç sorgu aynı anlık görüntüyü görür; run, parçalar ve gelen kutusu aynı sürümden gelir.
        await using var tx = await conn.BeginTransactionAsync(System.Data.IsolationLevel.RepeatableRead, ct);
        await using var batch = new NpgsqlBatch(conn, tx);
        AddIndexOnly(batch);
        var run = Add(batch,
            "SELECT create_request_id, status, exec_status, start_time, state_version, next_entry_id, last_write_version, info, info_codec, info_ver " +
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
        var (requestId, status, execStatus, startTime) =
            (r.GetString(0), (FlowRunStatus)r.GetInt16(1), (int)r.GetInt16(2), r.GetFieldValue<DateTimeOffset>(3));
        var (version, nextEntry, lastWriteVersion, info) = (r.GetInt64(4), r.GetInt64(5), r.GetInt64(6), ReadBlob(r, 7));

        var steps = new Dictionary<long, Blob>();
        var alarms = new Dictionary<string, Blob>();
        var links = new Dictionary<long, Blob>();
        var stepInputs = new Dictionary<long, Blob>();
        var nexusOperations = new Dictionary<long, Blob>();
        var callbacks = new Dictionary<long, Blob>();
        await r.NextResultAsync(ct);
        while (await r.ReadAsync(ct))
        {
            FlowParts.Add((FlowPartKind)r.GetInt16(0), r.GetString(1), ReadBlob(r, 2), steps, alarms, links, stepInputs, nexusOperations, callbacks);
        }

        var inbox = new List<Blob>();
        await r.NextResultAsync(ct);
        while (await r.ReadAsync(ct))
        {
            inbox.Add(ReadBlob(r, 0));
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
        if (flows.Count == 0)
        {
            return [];
        }
        // LATERAL ... LIMIT 1: istatistik ne derse desin run başına bir birincil anahtar araması (tablo taraması seçilemez).
        await using var select = db.CreateCommand(
            "SELECT k.realm_id, k.flow_id, k.run_id FROM unnest($2, $3, $4) AS k(realm_id, flow_id, run_id) CROSS JOIN LATERAL " +
            "(SELECT 1 FROM flow_run r WHERE r.cell_no = $1 AND r.realm_id = k.realm_id AND r.flow_id = k.flow_id AND r.run_id = k.run_id LIMIT 1) f");
        select.Parameters.Add(new NpgsqlParameter<int> { TypedValue = cell.Value });
        select.Parameters.Add(new NpgsqlParameter<Guid[]> { TypedValue = [.. flows.Select(f => f.Realm.Value)] });
        select.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = [.. flows.Select(f => f.FlowId)] });
        select.Parameters.Add(new NpgsqlParameter<Guid[]> { TypedValue = [.. flows.Select(f => f.RunId)] });
        var stored = new List<FlowRef>(flows.Count);
        await using var r = await select.ExecuteReaderAsync(ct);
        while (await r.ReadAsync(ct))
        {
            stored.Add(new FlowRef(new RealmId(r.GetGuid(0)), r.GetString(1), r.GetGuid(2)));
        }
        return stored;
    }

    public async ValueTask<IReadOnlyList<FlowRunSummary>> ListRunsAsync(CellId cell, FlowRef? after, int limit, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        await using var select = db.CreateCommand(
            "SELECT realm_id, flow_id, run_id, state_version, next_entry_id, info, info_codec, info_ver FROM flow_run WHERE cell_no = $1" +
            (after is null ? " ORDER BY realm_id, flow_id, run_id LIMIT $2" : " AND (realm_id, flow_id, run_id) > ($3, $4, $5) ORDER BY realm_id, flow_id, run_id LIMIT $2"));
        select.Parameters.Add(new NpgsqlParameter<int> { TypedValue = cell.Value });
        select.Parameters.Add(new NpgsqlParameter<int> { TypedValue = limit });
        if (after is { } a)
        {
            select.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = a.Realm.Value });
            select.Parameters.Add(new NpgsqlParameter<string> { TypedValue = a.FlowId });
            select.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = a.RunId });
        }
        var runs = new List<FlowRunSummary>();
        await using var r = await select.ExecuteReaderAsync(ct);
        while (await r.ReadAsync(ct))
        {
            runs.Add(new FlowRunSummary(new FlowRef(new RealmId(r.GetGuid(0)), r.GetString(1), r.GetGuid(2)), r.GetInt64(3), r.GetInt64(4), ReadBlob(r, 5)));
        }
        return runs;
    }

    public async ValueTask<CurrentRun?> GetCurrentAsync(CellId cell, RealmId realm, string flowId, CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        return await ReadCurrentAsync(conn, null, cell, realm, flowId, forUpdate: false, ct);
    }

    private static readonly string[] DeleteRunsSql =
    [
        "DELETE FROM flow_part WHERE cell_no = $1 AND realm_id = $2 AND (flow_id, run_id) IN (SELECT * FROM unnest($3::text[], $4::uuid[]))",
        "DELETE FROM flow_inbox WHERE cell_no = $1 AND realm_id = $2 AND (flow_id, run_id) IN (SELECT * FROM unnest($3::text[], $4::uuid[]))",
        "DELETE FROM flow_current WHERE cell_no = $1 AND realm_id = $2 AND (flow_id, run_id) IN (SELECT * FROM unnest($3::text[], $4::uuid[]))",
        "DELETE FROM flow_run WHERE cell_no = $1 AND realm_id = $2 AND (flow_id, run_id) IN (SELECT * FROM unnest($3::text[], $4::uuid[]))",
    ];

    public async ValueTask<(FlowWriteOutcome Outcome, int Deleted)> DeleteRealmRunsAsync(DeleteRealmRunsRequest request, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentOutOfRangeException.ThrowIfLessThan(request.Limit, 1);
        ArgumentOutOfRangeException.ThrowIfLessThan(request.JournalNodeLimit, 1);
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        long? epoch;
        var flowIds = new List<string>();
        var runIds = new List<Guid>();
        var trees = new HashSet<Guid>();
        await using (var check = new NpgsqlBatch(conn, tx))
        {
            AddEpochCheck(check, request.Cell);
            var select = Add(check, "SELECT flow_id, run_id, journal_tree_id FROM flow_run WHERE cell_no = $1 AND realm_id = $2 LIMIT $3 FOR UPDATE");
            select.Parameters.Add(new NpgsqlParameter<int> { TypedValue = request.Cell.Value });
            select.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = request.Realm.Value });
            select.Parameters.Add(new NpgsqlParameter<int> { TypedValue = request.Limit });
            await using var r = await check.ExecuteReaderAsync(ct);
            epoch = await r.ReadAsync(ct) ? r.GetInt64(0) : null;
            await r.NextResultAsync(ct);
            while (await r.ReadAsync(ct))
            {
                flowIds.Add(r.GetString(0));
                runIds.Add(r.GetGuid(1));
                trees.Add(r.GetGuid(2));
            }
        }
        if (epoch != request.Epoch.Value)
        {
            await RollbackAsync(tx);
            return (FlowWriteOutcome.LeaseLost, 0);
        }
        if (flowIds.Count == 0)
        {
            await RollbackAsync(tx);
            return (FlowWriteOutcome.Committed, 0);
        }
        int nodes;
        await using (var journal = new NpgsqlCommand(
            "DELETE FROM journal_node WHERE ctid = ANY(ARRAY(SELECT ctid FROM journal_node WHERE cell_no = $1 AND tree_id = ANY($2) LIMIT $3))",
            conn, tx))
        {
            journal.Parameters.Add(new NpgsqlParameter<int> { TypedValue = request.Cell.Value });
            journal.Parameters.Add(new NpgsqlParameter<Guid[]> { TypedValue = [.. trees] });
            journal.Parameters.Add(new NpgsqlParameter<int> { TypedValue = request.JournalNodeLimit });
            nodes = await journal.ExecuteNonQueryAsync(ct);
        }
        if (nodes >= request.JournalNodeLimit)
        {
            await CommitAsync(tx, ct); // ağaçlarda düğüm kalmış olabilir: run'lar sonraki çağrıda
            return (FlowWriteOutcome.Committed, nodes);
        }
        await using var batch = new NpgsqlBatch(conn, tx);
        AddIndexOnly(batch);
        foreach (string sql in DeleteRunsSql)
        {
            var delete = Add(batch, sql);
            delete.Parameters.Add(new NpgsqlParameter<int> { TypedValue = request.Cell.Value });
            delete.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = request.Realm.Value });
            delete.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = [.. flowIds] });
            delete.Parameters.Add(new NpgsqlParameter<Guid[]> { TypedValue = [.. runIds] });
        }
        await batch.ExecuteNonQueryAsync(ct);
        await CommitAsync(tx, ct);
        return (FlowWriteOutcome.Committed, flowIds.Count + nodes);
    }

    public async ValueTask<FlowWriteOutcome> EnqueueAsync(CellId cell, Epoch epoch, IReadOnlyList<QueuedTask> tasks, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(tasks);
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        long? actual;
        await using (var check = new NpgsqlBatch(conn, tx))
        {
            AddEpochCheck(check, cell);
            await using var r = await check.ExecuteReaderAsync(ct);
            actual = await r.ReadAsync(ct) ? r.GetInt64(0) : null;
        }
        if (actual != epoch.Value)
        {
            await RollbackAsync(tx);
            return FlowWriteOutcome.LeaseLost;
        }
        await using var batch = new NpgsqlBatch(conn, tx);
        AddInsertTasks(batch, cell, tasks);
        await batch.ExecuteNonQueryAsync(ct);
        await CommitAsync(tx, ct);
        return FlowWriteOutcome.Committed;
    }

    public async ValueTask<FlowWriteOutcome> DeleteRunAsync(DeleteRunRequest request, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(request);
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        long? epoch, version;
        await using (var check = new NpgsqlBatch(conn, tx))
        {
            AddEpochCheck(check, request.Cell);
            var run = Add(check, "SELECT state_version FROM flow_run WHERE cell_no = $1 AND realm_id = $2 AND flow_id = $3 AND run_id = $4 FOR UPDATE");
            AddRunKey(run.Parameters, request.Cell, request.Flow);
            await using var r = await check.ExecuteReaderAsync(ct);
            epoch = await r.ReadAsync(ct) ? r.GetInt64(0) : null;
            await r.NextResultAsync(ct);
            version = await r.ReadAsync(ct) ? r.GetInt64(0) : null;
        }
        if (epoch != request.Epoch.Value)
        {
            await RollbackAsync(tx);
            return FlowWriteOutcome.LeaseLost;
        }
        if (version != request.ExpectedStateVersion)
        {
            await RollbackAsync(tx);
            return FlowWriteOutcome.ConditionFailed;
        }
        await using var batch = new NpgsqlBatch(conn, tx);
        AddIndexOnly(batch);
        foreach (string sql in DeleteRunSql)
        {
            AddRunKey(Add(batch, sql).Parameters, request.Cell, request.Flow);
        }
        AddInsertTasks(batch, request.Cell, request.Tasks);
        await batch.ExecuteNonQueryAsync(ct);
        await CommitAsync(tx, ct);
        return FlowWriteOutcome.Committed;
    }

    private static readonly string[] DeleteRunSql =
    [
        "DELETE FROM flow_part WHERE cell_no = $1 AND realm_id = $2 AND flow_id = $3 AND run_id = $4",
        "DELETE FROM flow_inbox WHERE cell_no = $1 AND realm_id = $2 AND flow_id = $3 AND run_id = $4",
        "DELETE FROM flow_current WHERE cell_no = $1 AND realm_id = $2 AND flow_id = $3 AND run_id = $4",
        "DELETE FROM flow_run WHERE cell_no = $1 AND realm_id = $2 AND flow_id = $3 AND run_id = $4",
    ];

    public async ValueTask<int> DeleteJournalTreeAsync(CellId cell, Guid tree, int limit, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        await using var delete = db.CreateCommand(
            "DELETE FROM journal_node WHERE ctid = ANY(ARRAY(SELECT ctid FROM journal_node WHERE cell_no = $1 AND tree_id = $2 " +
            "AND NOT EXISTS (SELECT 1 FROM flow_run WHERE cell_no = $1 AND journal_tree_id = $2) LIMIT $3))");
        delete.Parameters.Add(new NpgsqlParameter<int> { TypedValue = cell.Value });
        delete.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = tree });
        delete.Parameters.Add(new NpgsqlParameter<int> { TypedValue = limit });
        return await delete.ExecuteNonQueryAsync(ct);
    }

    public async ValueTask<JournalTreeScan> ScanOrphanJournalTreesAsync(CellId cell, Guid? after, long writtenBeforeTxn, int limit, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        // Gevşek indeks taraması: birincil anahtarın (cell_no, tree_id) önekiyle sıradaki ağaca atlanır (ağacın düğümleri
        // okunmaz); en yüksek txn yalnızca kullanılmayan ağaçta sorulur.
        var orphans = new List<Guid>();
        var cursor = after ?? Guid.Empty;
        for (int scanned = 0; scanned < limit; scanned++)
        {
            await using var next = db.CreateCommand("SELECT tree_id FROM journal_node WHERE cell_no = $1 AND tree_id > $2 ORDER BY tree_id LIMIT 1");
            next.Parameters.Add(new NpgsqlParameter<int> { TypedValue = cell.Value });
            next.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = cursor });
            if (await next.ExecuteScalarAsync(ct) is not Guid tree)
            {
                return new JournalTreeScan(orphans, null);
            }
            cursor = tree;
            await using var check = db.CreateCommand(
                "SELECT CASE WHEN EXISTS (SELECT 1 FROM flow_run WHERE cell_no = $1 AND journal_tree_id = $2) THEN false " +
                "ELSE (SELECT max(txn_no) FROM journal_node WHERE cell_no = $1 AND tree_id = $2) < $3 END");
            check.Parameters.Add(new NpgsqlParameter<int> { TypedValue = cell.Value });
            check.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = tree });
            check.Parameters.Add(new NpgsqlParameter<long> { TypedValue = writtenBeforeTxn });
            if (await check.ExecuteScalarAsync(ct) is true)
            {
                orphans.Add(tree);
            }
        }
        return new JournalTreeScan(orphans, cursor);
    }

    // ---------------------------------------------------------------- okuma yardımcıları

    /// <summary>
    /// Bu transaction'ın kalan ifadeleri tablo taramasına düşmesin (ayar transaction'la biter). <c>flow_part</c> ve
    /// <c>flow_inbox</c>'ta az canlı satır, çok yazma ve silme vardır: satır sayısı tahmini sıfıra yakınken ölü kayıtlarla
    /// şişmiş indeks planlayıcıya pahalı görünür, o da birincil anahtarla silmek için bütün tabloyu (ölü satırlarla
    /// birlikte) tarar; plan bağlantıda önbellekte kaldığından tablo büyüdükçe her silme yavaşlar.
    /// </summary>
    private static void AddIndexOnly(NpgsqlBatch batch) => Add(batch, "SET LOCAL enable_seqscan = off");

    private static void AddEpochCheck(NpgsqlBatch batch, CellId cell)
    {
        var c = Add(batch, "SELECT epoch FROM cell_lease WHERE cell_no = $1 FOR SHARE");
        c.Parameters.Add(new NpgsqlParameter<int> { TypedValue = cell.Value });
    }

    private static void AddSelectCurrent(NpgsqlBatch batch, CellId cell, RealmId realm, string flowId, bool forUpdate)
    {
        var c = Add(batch,
            "SELECT run_id, create_request_id, status, exec_status, start_time, last_write_version FROM flow_current WHERE cell_no = $1 AND realm_id = $2 AND flow_id = $3"
            + (forUpdate ? " FOR UPDATE" : ""));
        AddFlowKey(c.Parameters, cell, realm, flowId);
    }

    private static async ValueTask<CurrentRun?> ReadCurrentAsync(
        NpgsqlConnection conn, NpgsqlTransaction? tx, CellId cell, RealmId realm, string flowId, bool forUpdate, CancellationToken ct)
    {
        await using var batch = new NpgsqlBatch(conn, tx);
        AddSelectCurrent(batch, cell, realm, flowId, forUpdate);
        await using var r = await batch.ExecuteReaderAsync(ct);
        return await ReadCurrentRowAsync(r, ct);
    }

    private static async ValueTask<CurrentRun?> ReadCurrentRowAsync(NpgsqlDataReader r, CancellationToken ct) =>
        await r.ReadAsync(ct)
            ? new CurrentRun(r.GetGuid(0), r.GetString(1), (FlowRunStatus)r.GetInt16(2), r.GetInt16(3), r.GetFieldValue<DateTimeOffset>(4), r.GetInt64(5))
            : null;

    // ---------------------------------------------------------------- yazma yardımcıları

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

    private static Task RollbackAsync(NpgsqlTransaction tx) => tx.RollbackAsync(CancellationToken.None);

    /// <summary>
    /// Eklenmeyen journal düğümü varsa içeriği karşılaştırır (olağan yolda ek gidiş-dönüş yok). Farklı içerik: transaction
    /// geri alınır ve <see cref="JournalConflictException"/> yayılır; yazının hiçbir parçası commit edilmez.
    /// </summary>
    private static async ValueTask CheckJournalAsync(NpgsqlConnection conn, NpgsqlTransaction tx, IReadOnlyList<JournalAppend> appends,
        NpgsqlBatchCommand[] commands, CancellationToken ct)
    {
        try
        {
            await PostgresJournalWrites.CheckInsertedAsync(conn, tx, appends, commands, ct);
        }
        catch (JournalConflictException)
        {
            await RollbackAsync(tx);
            throw;
        }
    }

    /// <summary>Current'ın şartlı eklenmesi; eklendiyse tek satırlık bir sonuç döner (RETURNING), yoksa boş.</summary>
    private static void AddInsertCurrent(NpgsqlBatch batch, CellId cell, FlowSnapshot s)
    {
        var c = Add(batch,
            "INSERT INTO flow_current (cell_no, realm_id, flow_id, run_id, create_request_id, status, exec_status, start_time, last_write_version) " +
            "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) ON CONFLICT (cell_no, realm_id, flow_id) DO NOTHING RETURNING 1");
        AddCurrentValues(c.Parameters, cell, s);
    }

    /// <summary>Current'ı yalnızca hâlâ <paramref name="fromRunId"/>'yi gösteriyorsa taşır (satır FOR UPDATE ile kilitli).</summary>
    private static void AddMoveCurrent(NpgsqlBatch batch, CellId cell, Guid fromRunId, FlowSnapshot s)
    {
        var c = Add(batch,
            "UPDATE flow_current SET run_id = $4, create_request_id = $5, status = $6, exec_status = $7, start_time = $8, last_write_version = $9 " +
            "WHERE cell_no = $1 AND realm_id = $2 AND flow_id = $3 AND run_id = $10");
        AddCurrentValues(c.Parameters, cell, s);
        c.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = fromRunId });
    }

    private static void AddCurrentValues(NpgsqlParameterCollection p, CellId cell, FlowSnapshot s)
    {
        AddRunKey(p, cell, s.Flow);
        p.Add(new NpgsqlParameter<string> { TypedValue = s.CreateRequestId });
        p.Add(new NpgsqlParameter<short> { TypedValue = (short)s.Status });
        p.Add(new NpgsqlParameter<short> { TypedValue = (short)s.ExecutionStatus });
        p.Add(new NpgsqlParameter<DateTimeOffset> { TypedValue = s.StartTime });
        p.Add(new NpgsqlParameter<long> { TypedValue = s.LastWriteVersion });
    }

    private static void AddInsertRun(NpgsqlBatch batch, CellId cell, FlowSnapshot s)
    {
        var c = Add(batch,
            "INSERT INTO flow_run (cell_no, realm_id, flow_id, run_id, create_request_id, status, exec_status, start_time, state_version, next_entry_id, last_write_version, info, info_codec, info_ver, journal_tree_id) " +
            "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)");
        AddRunKey(c.Parameters, cell, s.Flow);
        c.Parameters.Add(new NpgsqlParameter<string> { TypedValue = s.CreateRequestId });
        c.Parameters.Add(new NpgsqlParameter<short> { TypedValue = (short)s.Status });
        c.Parameters.Add(new NpgsqlParameter<short> { TypedValue = (short)s.ExecutionStatus });
        c.Parameters.Add(new NpgsqlParameter<DateTimeOffset> { TypedValue = s.StartTime });
        c.Parameters.Add(new NpgsqlParameter<long> { TypedValue = s.StateVersion });
        c.Parameters.Add(new NpgsqlParameter<long> { TypedValue = s.NextEntryId });
        c.Parameters.Add(new NpgsqlParameter<long> { TypedValue = s.LastWriteVersion });
        AddBlob(c.Parameters, s.Info);
        c.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = s.JournalTreeId });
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
