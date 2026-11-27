using Npgsql;
using Seyir.Core;
using Seyir.Core.Ports;
using Seyir.Core.Queues;

namespace Seyir.Persistence.Postgres;

/// <summary>IJournalStore'un PostgreSQL uygulaması.</summary>
public sealed class PostgresJournalStore(NpgsqlDataSource db) : IJournalStore
{
    public async ValueTask AppendAsync(JournalAppend append, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(append);
        int inserted;
        await using (var insert = db.CreateCommand(
            "INSERT INTO journal_node (cell_no, tree_id, branch_id, node_no, txn_no, prev_txn_no, event_version, events, events_codec, events_ver) " +
            "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) ON CONFLICT (cell_no, tree_id, branch_id, node_no, txn_no) DO NOTHING"))
        {
            AddNodeKey(insert.Parameters, append);
            insert.Parameters.Add(new NpgsqlParameter<long> { TypedValue = append.PrevTxnId });
            insert.Parameters.Add(new NpgsqlParameter<long> { TypedValue = append.EventVersion });
            PostgresFlowStore.AddBlob(insert.Parameters, append.Events);
            // Journal yazısı idempotenttir: belirsiz bir sonuçtan sonra aynı düğüm tekrar yazılabilir.
            inserted = await PostgresErrors.ExecuteWriteAsync(insert, ct);
        }
        if (inserted == 1)
        {
            return;
        }

        // Aynı (düğüm, txn) zaten var: aynı içerikse tekrar, farklıysa mantık hatası.
        await using var existing = db.CreateCommand(
            "SELECT prev_txn_no, events FROM journal_node WHERE cell_no = $1 AND tree_id = $2 AND branch_id = $3 AND node_no = $4 AND txn_no = $5");
        AddNodeKey(existing.Parameters, append);
        await using var r = await existing.ExecuteReaderAsync(ct);
        if (!await r.ReadAsync(ct) || r.GetInt64(0) != append.PrevTxnId || !r.GetFieldValue<byte[]>(1).AsSpan().SequenceEqual(append.Events.Data.Span))
        {
            throw new JournalConflictException($"Journal node {append.NodeId}/{append.TxnId} already exists with different content.");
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

    public async ValueTask RangeCompleteAsync(CellId cell, CellQueueKind kind, QueueKey inclusiveMin, QueueKey exclusiveMax, CancellationToken ct)
    {
        QueueRange.Validate(inclusiveMin, exclusiveMax);
        await using var delete = db.CreateCommand(
            "DELETE FROM cell_queue WHERE cell_no = $1 AND queue_kind = $2 AND (fire_at, task_no) >= ($3, $4) AND (fire_at, task_no) < ($5, $6)");
        AddRange(delete.Parameters, cell, kind, inclusiveMin, exclusiveMax);
        await delete.ExecuteNonQueryAsync(ct); // tekrar çalıştırılması zararsız: belirsiz sonuç yeniden denenebilir
    }

    public async ValueTask ParkAsync(CellId cell, CellQueueKind kind, QueueKey key, CancellationToken ct)
    {
        // Tek ifade: taşıma atomik; tekrar çalıştırılması zararsız.
        await using var move = db.CreateCommand(
            "WITH moved AS (DELETE FROM cell_queue WHERE cell_no = $1 AND queue_kind = $2 AND fire_at = $3 AND task_no = $4 " +
            "RETURNING cell_no, fire_at, task_no, payload, payload_codec, payload_ver) " +
            "INSERT INTO cell_queue (cell_no, queue_kind, fire_at, task_no, payload, payload_codec, payload_ver) " +
            "SELECT cell_no, $5, fire_at, task_no, payload, payload_codec, payload_ver FROM moved ON CONFLICT DO NOTHING");
        move.Parameters.Add(new NpgsqlParameter<int> { TypedValue = cell.Value });
        move.Parameters.Add(new NpgsqlParameter<short> { TypedValue = (short)kind });
        move.Parameters.Add(new NpgsqlParameter<long> { TypedValue = key.FireAtTicks });
        move.Parameters.Add(new NpgsqlParameter<long> { TypedValue = key.TaskId });
        move.Parameters.Add(new NpgsqlParameter<short> { TypedValue = (short)ParkedQueueKind.Of(kind) });
        await move.ExecuteNonQueryAsync(ct);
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
