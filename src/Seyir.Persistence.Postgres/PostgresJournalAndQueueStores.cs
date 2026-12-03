using Npgsql;
using Seyir.Core;
using Seyir.Core.Ports;
using Seyir.Core.Queues;

namespace Seyir.Persistence.Postgres;

/// <summary>
/// IJournalStore'un PostgreSQL uygulaması. Motorun düğümleri flow yazısının transaction'ında gider
/// (<see cref="PostgresJournalWrites"/>, <see cref="PostgresFlowStore"/>); <see cref="AppendAsync"/> tek başına, kendi
/// (autocommit) yazısıdır.
/// </summary>
public sealed class PostgresJournalStore(NpgsqlDataSource db) : IJournalStore
{
    public async ValueTask AppendAsync(JournalAppend append, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(append);
        int inserted;
        await using (var insert = db.CreateCommand(PostgresJournalWrites.InsertSql))
        {
            PostgresJournalWrites.AddInsertValues(insert.Parameters, append);
            // Journal yazısı idempotenttir: belirsiz bir sonuçtan sonra aynı düğüm tekrar yazılabilir.
            inserted = await PostgresErrors.ExecuteWriteAsync(insert, ct);
        }
        if (inserted != 1)
        {
            await using var conn = await db.OpenConnectionAsync(ct);
            await PostgresJournalWrites.ThrowIfDifferentAsync(conn, null, append, ct);
        }
    }

    public async ValueTask<JournalPage> ReadAsync(JournalRead read, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(read);
        ArgumentOutOfRangeException.ThrowIfLessThan(read.PageSize, 1);

        int limit = JournalPaging.RawLimit(read);
        var rows = await ReadRowsAsync(read, read.MinNodeId, read.ExclusiveMaxNodeId, limit, ct);
        bool full = rows.Count >= limit;
        if (JournalPaging.NeedsWholeNode(rows, read))
        {
            // Ham sayfa tek bir düğümün (çok sayıda sahipsiz) yazısıyla doldu: o düğümün tamamını oku.
            long node = rows[0].NodeId;
            var whole = await ReadRowsAsync(read, node, node + 1, int.MaxValue, ct);
            var rest = await ReadRowsAsync(read, node + 1, read.ExclusiveMaxNodeId, limit, ct);
            rows = [.. whole, .. rest];
            full = rest.Count >= limit;
        }
        return JournalPaging.Page(rows, full, read);
    }

    private async ValueTask<List<JournalRow>> ReadRowsAsync(JournalRead read, long from, long to, int limit, CancellationToken ct)
    {
        await using var select = db.CreateCommand(
            "SELECT node_no, txn_no, prev_txn_no, events, events_codec, events_ver FROM journal_node " +
            "WHERE cell_no = $1 AND tree_id = $2 AND branch_id = $3 AND node_no >= $4 AND node_no < $5 " +
            "ORDER BY node_no ASC, txn_no DESC LIMIT $6");
        select.Parameters.Add(new NpgsqlParameter<int> { TypedValue = read.Cell.Value });
        select.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = read.TreeId });
        select.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = read.BranchId });
        select.Parameters.Add(new NpgsqlParameter<long> { TypedValue = from });
        select.Parameters.Add(new NpgsqlParameter<long> { TypedValue = to });
        select.Parameters.Add(new NpgsqlParameter<int> { TypedValue = limit });

        var rows = new List<JournalRow>();
        await using var r = await select.ExecuteReaderAsync(ct);
        while (await r.ReadAsync(ct))
        {
            rows.Add(new JournalRow(r.GetInt64(0), r.GetInt64(1), r.GetInt64(2), PostgresFlowStore.ReadBlob(r, 3)));
        }
        return rows;
    }
}

/// <summary>
/// Journal düğümü yazısının ortak parçaları: tek başına yazı (<see cref="PostgresJournalStore.AppendAsync"/>) ve flow
/// yazısının batch'i (<see cref="PostgresFlowStore"/>) aynı SQL'i ve aynı tekrar kuralını kullanır. Ekleme
/// <c>ON CONFLICT DO NOTHING</c>'dir; satır eklenmediyse (aynı düğüm, txn zaten var) içerik karşılaştırılır.
/// </summary>
internal static class PostgresJournalWrites
{
    public const string InsertSql =
        "INSERT INTO journal_node (cell_no, tree_id, branch_id, node_no, txn_no, prev_txn_no, event_version, events, events_codec, events_ver) " +
        "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) ON CONFLICT (cell_no, tree_id, branch_id, node_no, txn_no) DO NOTHING";

    /// <summary>Düğümleri batch'e ekler; sonuçlarına (<see cref="NpgsqlBatchCommand.RecordsAffected"/>) bakmak için komutları döner.</summary>
    public static NpgsqlBatchCommand[] AddInserts(NpgsqlBatch batch, IReadOnlyList<JournalAppend> appends)
    {
        var commands = new NpgsqlBatchCommand[appends.Count];
        for (int i = 0; i < appends.Count; i++)
        {
            var command = new NpgsqlBatchCommand(InsertSql);
            AddInsertValues(command.Parameters, appends[i]);
            batch.BatchCommands.Add(command);
            commands[i] = command;
        }
        return commands;
    }

    /// <summary>
    /// Batch çalıştıktan sonra: eklenmeyen düğüm varsa aynı transaction'da içeriği karşılaştırır; aynıysa tekrar sayılır,
    /// farklıysa <see cref="JournalConflictException"/> (çağıran transaction'ı geri alır).
    /// </summary>
    public static async ValueTask CheckInsertedAsync(NpgsqlConnection conn, NpgsqlTransaction tx, IReadOnlyList<JournalAppend> appends,
        NpgsqlBatchCommand[] commands, CancellationToken ct)
    {
        for (int i = 0; i < commands.Length; i++)
        {
            if (commands[i].RecordsAffected != 1)
            {
                await ThrowIfDifferentAsync(conn, tx, appends[i], ct);
            }
        }
    }

    public static async ValueTask ThrowIfDifferentAsync(NpgsqlConnection conn, NpgsqlTransaction? tx, JournalAppend append, CancellationToken ct)
    {
        // Aynı (düğüm, txn) zaten var: aynı içerikse tekrar, farklıysa mantık hatası.
        await using var existing = new NpgsqlCommand(
            "SELECT prev_txn_no, events FROM journal_node WHERE cell_no = $1 AND tree_id = $2 AND branch_id = $3 AND node_no = $4 AND txn_no = $5", conn, tx);
        AddNodeKey(existing.Parameters, append);
        await using var r = await existing.ExecuteReaderAsync(ct);
        if (!await r.ReadAsync(ct) || r.GetInt64(0) != append.PrevTxnId || !r.GetFieldValue<byte[]>(1).AsSpan().SequenceEqual(append.Events.Data.Span))
        {
            throw new JournalConflictException($"Journal node {append.NodeId}/{append.TxnId} already exists with different content.");
        }
    }

    public static void AddInsertValues(NpgsqlParameterCollection p, JournalAppend append)
    {
        AddNodeKey(p, append);
        p.Add(new NpgsqlParameter<long> { TypedValue = append.PrevTxnId });
        p.Add(new NpgsqlParameter<long> { TypedValue = append.EventVersion });
        PostgresFlowStore.AddBlob(p, append.Events);
    }

    private static void AddNodeKey(NpgsqlParameterCollection p, JournalAppend append)
    {
        p.Add(new NpgsqlParameter<int> { TypedValue = append.Cell.Value });
        p.Add(new NpgsqlParameter<Guid> { TypedValue = append.TreeId });
        p.Add(new NpgsqlParameter<Guid> { TypedValue = append.BranchId });
        p.Add(new NpgsqlParameter<long> { TypedValue = append.NodeId });
        p.Add(new NpgsqlParameter<long> { TypedValue = append.TxnId });
    }
}

/// <summary>ICellQueueStore'un PostgreSQL uygulaması. (fire_at, task_no) satır karşılaştırması birincil anahtar index'ini kullanır.</summary>
public sealed class PostgresCellQueueStore(NpgsqlDataSource db) : ICellQueueStore
{
    public async ValueTask<QueuePage> ReadAsync(CellId cell, CellQueueKind kind, QueueKey inclusiveMin, QueueKey exclusiveMax, int batchSize, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(batchSize, 1);
        await using var select = db.CreateCommand(
            "SELECT fire_at, task_no, payload, payload_codec, payload_ver FROM cell_queue " +
            "WHERE cell_no = $1 AND queue_kind = $2 AND (fire_at, task_no) >= ($3, $4) AND (fire_at, task_no) < ($5, $6) " +
            "ORDER BY fire_at, task_no LIMIT $7");
        AddRange(select.Parameters, cell, kind, inclusiveMin, exclusiveMax);
        select.Parameters.Add(new NpgsqlParameter<int> { TypedValue = batchSize + 1 });

        var tasks = new List<QueuedTask>(batchSize);
        QueueKey? next = null;
        await using var r = await select.ExecuteReaderAsync(ct);
        while (await r.ReadAsync(ct))
        {
            var key = new QueueKey(r.GetInt64(0), r.GetInt64(1));
            if (tasks.Count == batchSize)
            {
                next = key;
                break;
            }
            tasks.Add(new QueuedTask(kind, key, PostgresFlowStore.ReadBlob(r, 2)));
        }
        return new QueuePage(tasks, next);
    }

    public async ValueTask<bool> RangeCompleteAsync(CellId cell, Epoch epoch, CellQueueKind kind, QueueKey inclusiveMin, QueueKey exclusiveMax, CancellationToken ct)
    {
        QueueRange.Validate(inclusiveMin, exclusiveMax);
        // Tek ifade: kira satırı FOR SHARE (devralmanın epoch artışı bu silme bitene kadar bekler, sonra gelen silme
        // reddedilir); epoch tutmazsa hiçbir şey silinmez. Tekrar çalıştırılması zararsız.
        await using var delete = db.CreateCommand(
            "WITH lease AS (SELECT 1 FROM cell_lease WHERE cell_no = $1 AND epoch = $7 FOR SHARE), " +
            "gone AS (DELETE FROM cell_queue WHERE EXISTS (SELECT 1 FROM lease) AND cell_no = $1 AND queue_kind = $2 " +
            "AND (fire_at, task_no) >= ($3, $4) AND (fire_at, task_no) < ($5, $6) RETURNING 1) " +
            "SELECT EXISTS (SELECT 1 FROM lease)");
        AddRange(delete.Parameters, cell, kind, inclusiveMin, exclusiveMax);
        delete.Parameters.Add(new NpgsqlParameter<long> { TypedValue = epoch.Value });
        return (bool)(await delete.ExecuteScalarAsync(ct))!;
    }

    public async ValueTask<bool> ParkAsync(CellId cell, Epoch epoch, CellQueueKind kind, QueueKey key, CancellationToken ct)
    {
        // Tek ifade: fence, taşıma atomik; tekrar çalıştırılması zararsız.
        await using var move = db.CreateCommand(
            "WITH lease AS (SELECT 1 FROM cell_lease WHERE cell_no = $1 AND epoch = $6 FOR SHARE), " +
            "moved AS (DELETE FROM cell_queue WHERE EXISTS (SELECT 1 FROM lease) AND cell_no = $1 AND queue_kind = $2 AND fire_at = $3 AND task_no = $4 " +
            "RETURNING cell_no, fire_at, task_no, payload, payload_codec, payload_ver), " +
            "ins AS (INSERT INTO cell_queue (cell_no, queue_kind, fire_at, task_no, payload, payload_codec, payload_ver) " +
            "SELECT cell_no, $5, fire_at, task_no, payload, payload_codec, payload_ver FROM moved ON CONFLICT DO NOTHING RETURNING 1) " +
            "SELECT EXISTS (SELECT 1 FROM lease)");
        move.Parameters.Add(new NpgsqlParameter<int> { TypedValue = cell.Value });
        move.Parameters.Add(new NpgsqlParameter<short> { TypedValue = (short)kind });
        move.Parameters.Add(new NpgsqlParameter<long> { TypedValue = key.FireAtTicks });
        move.Parameters.Add(new NpgsqlParameter<long> { TypedValue = key.TaskId });
        move.Parameters.Add(new NpgsqlParameter<short> { TypedValue = (short)ParkedQueueKind.Of(kind) });
        move.Parameters.Add(new NpgsqlParameter<long> { TypedValue = epoch.Value });
        return (bool)(await move.ExecuteScalarAsync(ct))!;
    }

    private static void AddRange(NpgsqlParameterCollection p, CellId cell, CellQueueKind kind, QueueKey min, QueueKey max)
    {
        p.Add(new NpgsqlParameter<int> { TypedValue = cell.Value });
        p.Add(new NpgsqlParameter<short> { TypedValue = (short)kind });
        p.Add(new NpgsqlParameter<long> { TypedValue = min.FireAtTicks });
        p.Add(new NpgsqlParameter<long> { TypedValue = min.TaskId });
        p.Add(new NpgsqlParameter<long> { TypedValue = max.FireAtTicks });
        p.Add(new NpgsqlParameter<long> { TypedValue = max.TaskId });
    }
}
