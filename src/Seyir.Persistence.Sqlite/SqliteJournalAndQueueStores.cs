using Seyir.Core;
using Seyir.Core.Ports;
using Seyir.Core.Queues;

namespace Seyir.Persistence.Sqlite;

/// <summary>IJournalStore'un SQLite uygulaması.</summary>
public sealed class SqliteJournalStore(SqliteDatabase db) : IJournalStore
{
    public async ValueTask AppendAsync(JournalAppend append, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(append);
        await db.WriteAsync(async (conn, tx, token) =>
        {
            await using var insert = conn.CreateCommand();
            insert.Transaction = tx;
            insert.CommandText =
                "INSERT INTO journal_node (cell_no, tree_id, branch_id, node_no, txn_no, prev_txn_no, event_version, events, events_codec, events_ver) " +
                "VALUES ($cell, $tree, $branch, $node, $txn, $prev, $ev, $data, $codec, $ver) " +
                "ON CONFLICT (cell_no, tree_id, branch_id, node_no, txn_no) DO NOTHING;";
            insert.Parameters.AddWithValue("$cell", append.Cell.Value);
            insert.Parameters.AddWithValue("$tree", append.TreeId.ToByteArray());
            insert.Parameters.AddWithValue("$branch", append.BranchId.ToByteArray());
            insert.Parameters.AddWithValue("$node", append.NodeId);
            insert.Parameters.AddWithValue("$txn", append.TxnId);
            insert.Parameters.AddWithValue("$prev", append.PrevTxnId);
            insert.Parameters.AddWithValue("$ev", append.EventVersion);
            insert.Parameters.AddWithValue("$data", append.Events.Data.ToArray());
            insert.Parameters.AddWithValue("$codec", (int)append.Events.Format.Codec);
            insert.Parameters.AddWithValue("$ver", (int)append.Events.Format.Version);
            await insert.ExecuteNonQueryAsync(token);
            return true;
        }, ct);
    }

    public async ValueTask<JournalPage> ReadAsync(JournalRead read, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(read);
        ArgumentOutOfRangeException.ThrowIfLessThan(read.PageSize, 1);
        long from = Math.Max(read.MinNodeId, read.AfterNodeId + 1);

        await using var conn = await db.OpenAsync(ct);
        await using var select = conn.CreateCommand();
        // Sayfa boyutundan fazla satır okunur: aynı düğümün sahipsiz txn'leri de gelebilir.
        select.CommandText =
            "SELECT node_no, txn_no, prev_txn_no, events, events_codec, events_ver FROM journal_node " +
            "WHERE cell_no = $cell AND tree_id = $tree AND branch_id = $branch AND node_no >= $from AND node_no < $to " +
            "ORDER BY node_no ASC, txn_no DESC LIMIT $limit;";
        select.Parameters.AddWithValue("$cell", read.Cell.Value);
        select.Parameters.AddWithValue("$tree", read.TreeId.ToByteArray());
        select.Parameters.AddWithValue("$branch", read.BranchId.ToByteArray());
        select.Parameters.AddWithValue("$from", from);
        select.Parameters.AddWithValue("$to", read.ExclusiveMaxNodeId);
        select.Parameters.AddWithValue("$limit", read.PageSize * 4);

        var rows = new List<JournalRow>();
        await using (var r = await select.ExecuteReaderAsync(ct))
        {
            while (await r.ReadAsync(ct))
            {
                var events = SqliteBlobs.Read(r, 3);
                rows.Add(new JournalRow(r.GetInt64(0), r.GetInt64(1), r.GetInt64(2), events));
            }
        }
        return JournalPaging.Page(rows, read);
    }
}

/// <summary>ICellQueueStore'un SQLite uygulaması.</summary>
public sealed class SqliteCellQueueStore(SqliteDatabase db) : ICellQueueStore
{
    public async ValueTask<QueuePage> ReadAsync(CellId cell, CellQueueKind kind, QueueKey inclusiveMin, QueueKey exclusiveMax, int batchSize, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(batchSize, 1);
        await using var conn = await db.OpenAsync(ct);
        await using var select = conn.CreateCommand();
        // (fire_at, task_no) sıralı karşılaştırma: satır-değer karşılaştırması index'i kullanır.
        select.CommandText =
            "SELECT fire_at, task_no, payload, payload_codec, payload_ver FROM cell_queue " +
            "WHERE cell_no = $cell AND queue_kind = $kind AND (fire_at, task_no) >= ($minF, $minT) AND (fire_at, task_no) < ($maxF, $maxT) " +
            "ORDER BY fire_at, task_no LIMIT $limit;";
        select.Parameters.AddWithValue("$cell", cell.Value);
        select.Parameters.AddWithValue("$kind", (int)kind);
        select.Parameters.AddWithValue("$minF", inclusiveMin.FireAtTicks);
        select.Parameters.AddWithValue("$minT", inclusiveMin.TaskId);
        select.Parameters.AddWithValue("$maxF", exclusiveMax.FireAtTicks);
        select.Parameters.AddWithValue("$maxT", exclusiveMax.TaskId);
        select.Parameters.AddWithValue("$limit", batchSize + 1);

        var tasks = new List<QueuedTask>(batchSize);
        QueueKey? next = null;
        await using var r = await select.ExecuteReaderAsync(ct);
        while (await r.ReadAsync(ct))
        {
            var key = new QueueKey(r.GetInt64(0), r.GetInt64(1));
            if (tasks.Count == batchSize)
            {
                next = key; // bir fazlası okundu: sonraki sayfa buradan başlar
                break;
            }
            tasks.Add(new QueuedTask(kind, key, SqliteBlobs.Read(r, 2)));
        }
        return new QueuePage(tasks, next);
    }

    public async ValueTask RangeCompleteAsync(CellId cell, CellQueueKind kind, QueueKey inclusiveMin, QueueKey exclusiveMax, CancellationToken ct)
    {
        QueueRange.Validate(inclusiveMin, exclusiveMax);
        await db.WriteAsync(async (conn, tx, token) =>
        {
            await using var delete = conn.CreateCommand();
            delete.Transaction = tx;
            delete.CommandText =
                "DELETE FROM cell_queue WHERE cell_no = $cell AND queue_kind = $kind " +
                "AND (fire_at, task_no) >= ($minF, $minT) AND (fire_at, task_no) < ($maxF, $maxT);";
            delete.Parameters.AddWithValue("$cell", cell.Value);
            delete.Parameters.AddWithValue("$kind", (int)kind);
            delete.Parameters.AddWithValue("$minF", inclusiveMin.FireAtTicks);
            delete.Parameters.AddWithValue("$minT", inclusiveMin.TaskId);
            delete.Parameters.AddWithValue("$maxF", exclusiveMax.FireAtTicks);
            delete.Parameters.AddWithValue("$maxT", exclusiveMax.TaskId);
            await delete.ExecuteNonQueryAsync(token);
            return true;
        }, ct);
    }
}
