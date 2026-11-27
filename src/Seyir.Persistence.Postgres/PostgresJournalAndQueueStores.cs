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
        await using var insert = db.CreateCommand(
            "INSERT INTO journal_node (cell_no, tree_id, branch_id, node_no, txn_no, prev_txn_no, event_version, events, events_codec, events_ver) " +
            "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) ON CONFLICT (cell_no, tree_id, branch_id, node_no, txn_no) DO NOTHING");
        insert.Parameters.Add(new NpgsqlParameter<int> { TypedValue = append.Cell.Value });
        insert.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = append.TreeId });
        insert.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = append.BranchId });
        insert.Parameters.Add(new NpgsqlParameter<long> { TypedValue = append.NodeId });
        insert.Parameters.Add(new NpgsqlParameter<long> { TypedValue = append.TxnId });
        insert.Parameters.Add(new NpgsqlParameter<long> { TypedValue = append.PrevTxnId });
        insert.Parameters.Add(new NpgsqlParameter<long> { TypedValue = append.EventVersion });
        PostgresFlowStore.AddBlob(insert.Parameters, append.Events);
        // Journal yazısı idempotenttir: belirsiz bir sonuçtan sonra aynı düğüm tekrar yazılabilir.
        await PostgresErrors.ExecuteWriteAsync(insert, ct);
    }

    public async ValueTask<JournalPage> ReadAsync(JournalRead read, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(read);
        ArgumentOutOfRangeException.ThrowIfLessThan(read.PageSize, 1);
        long from = Math.Max(read.MinNodeId, read.AfterNodeId + 1);

        await using var select = db.CreateCommand(
            "SELECT node_no, txn_no, prev_txn_no, events, events_codec, events_ver FROM journal_node " +
            "WHERE cell_no = $1 AND tree_id = $2 AND branch_id = $3 AND node_no >= $4 AND node_no < $5 " +
            "ORDER BY node_no ASC, txn_no DESC LIMIT $6");
        select.Parameters.Add(new NpgsqlParameter<int> { TypedValue = read.Cell.Value });
        select.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = read.TreeId });
        select.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = read.BranchId });
        select.Parameters.Add(new NpgsqlParameter<long> { TypedValue = from });
        select.Parameters.Add(new NpgsqlParameter<long> { TypedValue = read.ExclusiveMaxNodeId });
        select.Parameters.Add(new NpgsqlParameter<int> { TypedValue = read.PageSize * 4 });

        var rows = new List<JournalRow>();
        await using (var r = await select.ExecuteReaderAsync(ct))
        {
            while (await r.ReadAsync(ct))
            {
                rows.Add(new JournalRow(r.GetInt64(0), r.GetInt64(1), r.GetInt64(2), PostgresFlowStore.ReadBlob(r, 3)));
            }
        }
        return JournalPaging.Page(rows, read);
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
