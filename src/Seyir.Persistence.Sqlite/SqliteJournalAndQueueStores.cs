using Microsoft.Data.Sqlite;
using Seyir.Core;
using Seyir.Core.Ports;
using Seyir.Core.Queues;

namespace Seyir.Persistence.Sqlite;

/// <summary>
/// IJournalStore'un SQLite uygulaması. Motorun düğümleri flow yazısının transaction'ında gider
/// (<see cref="SqliteFlowStore"/>); <see cref="AppendAsync"/> tek başına, kendi transaction'ında yazar.
/// </summary>
public sealed class SqliteJournalStore(SqliteDatabase db) : IJournalStore
{
    public async ValueTask AppendAsync(JournalAppend append, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(append);
        await db.WriteAsync(async (conn, tx, token) =>
        {
            await SqliteJournalWrites.AppendAsync(conn, tx, append, token);
            return true;
        }, ct);
    }

    public async ValueTask<JournalPage> ReadAsync(JournalRead read, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(read);
        ArgumentOutOfRangeException.ThrowIfLessThan(read.PageSize, 1);
        await using var conn = await db.OpenAsync(ct);

        int limit = JournalPaging.RawLimit(read);
        var rows = await ReadRowsAsync(conn, read, read.MinNodeId, read.ExclusiveMaxNodeId, limit, ct);
        bool full = rows.Count >= limit;
        if (JournalPaging.NeedsWholeNode(rows, read))
        {
            // Ham sayfa tek bir düğümün (çok sayıda sahipsiz) yazısıyla doldu: o düğümün tamamını oku.
            long node = rows[0].NodeId;
            var whole = await ReadRowsAsync(conn, read, node, node + 1, int.MaxValue, ct);
            var rest = await ReadRowsAsync(conn, read, node + 1, read.ExclusiveMaxNodeId, limit, ct);
            rows = [.. whole, .. rest];
            full = rest.Count >= limit;
        }
        return JournalPaging.Page(rows, full, read);
    }

    private static async ValueTask<List<JournalRow>> ReadRowsAsync(SqliteConnection conn, JournalRead read, long from, long to, int limit, CancellationToken ct)
    {
        await using var select = conn.CreateCommand();
        select.CommandText =
            "SELECT node_no, txn_no, prev_txn_no, events, events_codec, events_ver FROM journal_node " +
            "WHERE cell_no = $cell AND tree_id = $tree AND branch_id = $branch AND node_no >= $from AND node_no < $to " +
            "ORDER BY node_no ASC, txn_no DESC LIMIT $limit;";
        select.Parameters.AddWithValue("$cell", read.Cell.Value);
        select.Parameters.AddWithValue("$tree", read.TreeId.ToByteArray());
        select.Parameters.AddWithValue("$branch", read.BranchId.ToByteArray());
        select.Parameters.AddWithValue("$from", from);
        select.Parameters.AddWithValue("$to", to);
        select.Parameters.AddWithValue("$limit", limit);

        var rows = new List<JournalRow>();
        await using var r = await select.ExecuteReaderAsync(ct);
        while (await r.ReadAsync(ct))
        {
            rows.Add(new JournalRow(r.GetInt64(0), r.GetInt64(1), r.GetInt64(2), SqliteBlobs.Read(r, 3)));
        }
        return rows;
    }

}

/// <summary>
/// Journal düğümü yazısı: tek başına yazı (<see cref="SqliteJournalStore.AppendAsync"/>) ve flow yazısı
/// (<see cref="SqliteFlowStore"/>) aynı SQL'i ve aynı tekrar kuralını kullanır. Aynı (düğüm, txn) aynı içerikle varsa
/// tekrar sayılır, farklı içerikle varsa <see cref="JournalConflictException"/> (çağıranın transaction'ı geri alınır).
/// </summary>
internal static class SqliteJournalWrites
{
    public static async ValueTask AppendAllAsync(SqliteConnection conn, SqliteTransaction tx,
        IReadOnlyList<JournalAppend> appends, CancellationToken ct)
    {
        foreach (var append in appends)
        {
            await AppendAsync(conn, tx, append, ct);
        }
    }

    public static async ValueTask AppendAsync(SqliteConnection conn, SqliteTransaction tx,
        JournalAppend append, CancellationToken ct)
    {
        await using (var insert = conn.CreateCommand())
        {
            insert.Transaction = tx;
            insert.CommandText =
                "INSERT INTO journal_node (cell_no, tree_id, branch_id, node_no, txn_no, prev_txn_no, event_version, events, events_codec, events_ver) " +
                "VALUES ($cell, $tree, $branch, $node, $txn, $prev, $ev, $data, $codec, $ver) " +
                "ON CONFLICT (cell_no, tree_id, branch_id, node_no, txn_no) DO NOTHING;";
            AddNodeKey(insert, append);
            insert.Parameters.AddWithValue("$prev", append.PrevTxnId);
            insert.Parameters.AddWithValue("$ev", append.EventVersion);
            SqliteBlobs.Add(insert, append.Events);
            if (await insert.ExecuteNonQueryAsync(ct) == 1)
            {
                return;
            }
        }

        // Aynı (düğüm, txn) zaten var: aynı içerikse tekrar (belirsiz commit sonrası), farklıysa mantık hatası.
        await using var existing = conn.CreateCommand();
        existing.Transaction = tx;
        existing.CommandText =
            "SELECT prev_txn_no, events FROM journal_node WHERE cell_no = $cell AND tree_id = $tree AND branch_id = $branch AND node_no = $node AND txn_no = $txn;";
        AddNodeKey(existing, append);
        await using var r = await existing.ExecuteReaderAsync(ct);
        if (!await r.ReadAsync(ct) || r.GetInt64(0) != append.PrevTxnId || !r.GetFieldValue<byte[]>(1).AsSpan().SequenceEqual(append.Events.Data.Span))
        {
            throw new JournalConflictException($"Journal node {append.NodeId}/{append.TxnId} already exists with different content.");
        }
    }

    private static void AddNodeKey(SqliteCommand c, JournalAppend append)
    {
        c.Parameters.AddWithValue("$cell", append.Cell.Value);
        c.Parameters.AddWithValue("$tree", append.TreeId.ToByteArray());
        c.Parameters.AddWithValue("$branch", append.BranchId.ToByteArray());
        c.Parameters.AddWithValue("$node", append.NodeId);
        c.Parameters.AddWithValue("$txn", append.TxnId);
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

        var tasks = new List<QueuedTask>(Math.Min(batchSize, 16)); // sayfaların çoğu boş ya da birkaç task: 256'lık dizi ≈ 12 KB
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

    public async ValueTask<bool> RangeCompleteAsync(CellId cell, Epoch epoch, CellQueueKind kind, QueueKey inclusiveMin, QueueKey exclusiveMax, CancellationToken ct)
    {
        QueueRange.Validate(inclusiveMin, exclusiveMax);
        return await db.WriteAsync(async (conn, tx, token) =>
        {
            if (!await SqliteFlowStore.EpochMatchesAsync(conn, tx, cell, epoch, token))
            {
                return false; // kira başkasında ya da yenilendi: hiçbir şey silinmez
            }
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

    public async ValueTask<bool> ParkAsync(CellId cell, Epoch epoch, CellQueueKind kind, QueueKey key, CancellationToken ct)
    {
        return await db.WriteAsync(async (conn, tx, token) =>
        {
            if (!await SqliteFlowStore.EpochMatchesAsync(conn, tx, cell, epoch, token))
            {
                return false;
            }
            await using var move = conn.CreateCommand();
            move.Transaction = tx;
            move.CommandText =
                "INSERT INTO cell_queue (cell_no, queue_kind, fire_at, task_no, payload, payload_codec, payload_ver) " +
                "SELECT cell_no, $parked, fire_at, task_no, payload, payload_codec, payload_ver FROM cell_queue " +
                "WHERE cell_no = $cell AND queue_kind = $kind AND fire_at = $fire AND task_no = $task ON CONFLICT DO NOTHING; " +
                "DELETE FROM cell_queue WHERE cell_no = $cell AND queue_kind = $kind AND fire_at = $fire AND task_no = $task;";
            move.Parameters.AddWithValue("$cell", cell.Value);
            move.Parameters.AddWithValue("$kind", (int)kind);
            move.Parameters.AddWithValue("$parked", (int)ParkedQueueKind.Of(kind));
            move.Parameters.AddWithValue("$fire", key.FireAtTicks);
            move.Parameters.AddWithValue("$task", key.TaskId);
            await move.ExecuteNonQueryAsync(token);
            return true;
        }, ct);
    }
}
