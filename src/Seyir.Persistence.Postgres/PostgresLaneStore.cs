using Npgsql;
using Seyir.Core;
using Seyir.Core.Ports;

namespace Seyir.Persistence.Postgres;

/// <summary>
/// ILaneStore'un PostgreSQL uygulaması. Yazılar ve silmeler lane satırını aynı transaction'da <c>FOR SHARE</c> ile
/// okuyup epoch'u doğrular; devralma (epoch artışı) satırı güncellediği için bu yazılarla sıralanır.
/// Ekleme dayanıklı commit edilir (dispatch kaydı ardından silinir); teslim edilmişlerin silinmesi eşzamansız
/// (<see cref="PostgresAsyncCommit"/>): kaybolursa işler yeniden okunur ve flow'un istek kimliği denetimi bayat bulur.
/// </summary>
public sealed class PostgresLaneStore(NpgsqlDataSource db) : ILaneStore
{
    public async ValueTask<Epoch> AcquireAsync(LaneKey lane, CancellationToken ct)
    {
        await using var upsert = db.CreateCommand(
            "INSERT INTO lane_state (realm_id, lane_name, lane_kind, epoch) VALUES ($1, $2, $3, 1) " +
            "ON CONFLICT (realm_id, lane_name, lane_kind) DO UPDATE SET epoch = lane_state.epoch + 1 RETURNING epoch");
        AddKey(upsert.Parameters, lane);
        return new Epoch((long)(await upsert.ExecuteScalarAsync(ct))!);
    }

    public async ValueTask<bool> AppendAsync(LaneKey lane, Epoch epoch, IReadOnlyList<LaneTask> tasks, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(tasks);
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        if (!await HoldsAsync(conn, tx, lane, epoch, ct))
        {
            await tx.RollbackAsync(CancellationToken.None);
            return false;
        }
        await using (var batch = new NpgsqlBatch(conn, tx))
        {
            foreach (var task in tasks)
            {
                var insert = new NpgsqlBatchCommand(
                    "INSERT INTO lane_task (realm_id, lane_name, lane_kind, subqueue, pass, task_no, payload, payload_codec, payload_ver) " +
                    "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) ON CONFLICT DO NOTHING");
                AddKey(insert.Parameters, lane);
                insert.Parameters.Add(new NpgsqlParameter<short> { TypedValue = task.Subqueue });
                insert.Parameters.Add(new NpgsqlParameter<long> { TypedValue = task.Pass });
                insert.Parameters.Add(new NpgsqlParameter<long> { TypedValue = task.TaskNo });
                PostgresFlowStore.AddBlob(insert.Parameters, task.Payload);
                batch.BatchCommands.Add(insert);
            }
            if (batch.BatchCommands.Count > 0)
            {
                await batch.ExecuteNonQueryAsync(ct);
            }
        }
        await CommitAsync(tx);
        return true;
    }

    public async ValueTask<IReadOnlyList<LaneTask>> ReadAsync(LaneKey lane, short subqueue, LaneCursor after, int limit, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        // Satır-değer karşılaştırması PK'nin (…, subqueue, pass, task_no) aralık taramasıdır.
        await using var select = db.CreateCommand(
            "SELECT subqueue, pass, task_no, payload, payload_codec, payload_ver FROM lane_task " +
            "WHERE realm_id = $1 AND lane_name = $2 AND lane_kind = $3 AND (subqueue, pass, task_no) > ($4, $5, $6) " +
            "ORDER BY subqueue, pass, task_no LIMIT $7");
        AddKey(select.Parameters, lane);
        select.Parameters.Add(new NpgsqlParameter<short> { TypedValue = subqueue });
        select.Parameters.Add(new NpgsqlParameter<long> { TypedValue = after.Pass });
        select.Parameters.Add(new NpgsqlParameter<long> { TypedValue = after.TaskNo });
        select.Parameters.Add(new NpgsqlParameter<int> { TypedValue = limit });
        var tasks = new List<LaneTask>();
        await using var r = await select.ExecuteReaderAsync(ct);
        while (await r.ReadAsync(ct))
        {
            tasks.Add(new LaneTask(r.GetInt64(2), PostgresFlowStore.ReadBlob(r, 3), r.GetInt16(0), r.GetInt64(1)));
        }
        return tasks;
    }

    public async ValueTask<IReadOnlyDictionary<short, long>> CountBySubqueueAsync(LaneKey lane, long limit, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        await using var count = db.CreateCommand(
            "SELECT subqueue, COUNT(*) FROM (SELECT subqueue FROM lane_task WHERE realm_id = $1 AND lane_name = $2 AND lane_kind = $3 " +
            "ORDER BY subqueue, pass, task_no LIMIT $4) AS t GROUP BY subqueue");
        AddKey(count.Parameters, lane);
        count.Parameters.Add(new NpgsqlParameter<long> { TypedValue = limit });
        var counts = new Dictionary<short, long>();
        await using var r = await count.ExecuteReaderAsync(ct);
        while (await r.ReadAsync(ct))
        {
            counts[r.GetInt16(0)] = r.GetInt64(1);
        }
        return counts;
    }

    public async ValueTask<long> MaxPassAsync(LaneKey lane, short subqueue, CancellationToken ct)
    {
        // PK'nin (…, subqueue, pass, task_no) sonundan tek satır (geriye tarama).
        await using var select = db.CreateCommand(
            "SELECT pass FROM lane_task WHERE realm_id = $1 AND lane_name = $2 AND lane_kind = $3 AND subqueue = $4 " +
            "ORDER BY pass DESC, task_no DESC LIMIT 1");
        AddKey(select.Parameters, lane);
        select.Parameters.Add(new NpgsqlParameter<short> { TypedValue = subqueue });
        return await select.ExecuteScalarAsync(ct) is long pass ? pass : 0;
    }

    public async ValueTask<long> CountAsync(LaneKey lane, long limit, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        await using var count = db.CreateCommand(
            "SELECT COUNT(*) FROM (SELECT 1 FROM lane_task WHERE realm_id = $1 AND lane_name = $2 AND lane_kind = $3 LIMIT $4) AS t");
        AddKey(count.Parameters, lane);
        count.Parameters.Add(new NpgsqlParameter<long> { TypedValue = limit });
        return (long)(await count.ExecuteScalarAsync(ct))!;
    }

    public async ValueTask<bool> CompleteAsync(LaneKey lane, Epoch epoch, IReadOnlyCollection<LaneTaskId> tasks, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(tasks);
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        if (!await HoldsAsync(conn, tx, lane, epoch, ct))
        {
            await tx.RollbackAsync(CancellationToken.None);
            return false;
        }
        await using (var batch = new NpgsqlBatch(conn, tx))
        {
            PostgresAsyncCommit.Add(batch);
            // Tam anahtarla: PK'nin nokta aramaları.
            var delete = new NpgsqlBatchCommand(
                "DELETE FROM lane_task WHERE realm_id = $1 AND lane_name = $2 AND lane_kind = $3 AND (subqueue, pass, task_no) IN " +
                "(SELECT * FROM unnest($4::smallint[], $5::bigint[], $6::bigint[]))");
            AddKey(delete.Parameters, lane);
            delete.Parameters.Add(new NpgsqlParameter<short[]> { TypedValue = [.. tasks.Select(t => t.Subqueue)] });
            delete.Parameters.Add(new NpgsqlParameter<long[]> { TypedValue = [.. tasks.Select(t => t.Pass)] });
            delete.Parameters.Add(new NpgsqlParameter<long[]> { TypedValue = [.. tasks.Select(t => t.TaskNo)] });
            batch.BatchCommands.Add(delete);
            await batch.ExecuteNonQueryAsync(ct);
        }
        await CommitAsync(tx);
        return true;
    }

    public async ValueTask<int> DeleteRealmAsync(RealmId realm, int limit, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var batch = new NpgsqlBatch(conn);
        var state = new NpgsqlBatchCommand("DELETE FROM lane_state WHERE realm_id = $1");
        state.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = realm.Value });
        batch.BatchCommands.Add(state);
        var tasks = new NpgsqlBatchCommand(
            "DELETE FROM lane_task WHERE (realm_id, lane_name, lane_kind, subqueue, pass, task_no) IN "
            + "(SELECT realm_id, lane_name, lane_kind, subqueue, pass, task_no FROM lane_task WHERE realm_id = $1 LIMIT $2)");
        tasks.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = realm.Value });
        tasks.Parameters.Add(new NpgsqlParameter<int> { TypedValue = limit });
        batch.BatchCommands.Add(tasks);
        await batch.ExecuteNonQueryAsync(ct); // batch tek transaction'da çalışır
        return tasks.RecordsAffected;
    }

    private static async ValueTask<bool> HoldsAsync(NpgsqlConnection conn, NpgsqlTransaction tx, LaneKey lane, Epoch epoch, CancellationToken ct)
    {
        await using var check = new NpgsqlCommand(
            "SELECT epoch FROM lane_state WHERE realm_id = $1 AND lane_name = $2 AND lane_kind = $3 FOR SHARE", conn, tx);
        AddKey(check.Parameters, lane);
        return await check.ExecuteScalarAsync(ct) is long current && current == epoch.Value;
    }

    /// <summary>Commit iptal edilemez; bağlantı hatasında sonuç bilinmiyor (çağıran tekrar dener: ekleme ve silme idempotent).</summary>
    private static async ValueTask CommitAsync(NpgsqlTransaction tx)
    {
        try
        {
            await tx.CommitAsync(CancellationToken.None);
        }
        catch (Exception ex) when (PostgresErrors.IsOutcomeUnknown(ex))
        {
            throw new CommitOutcomeUnknownException("PostgreSQL lane commit outcome unknown.", ex);
        }
    }

    private static void AddKey(NpgsqlParameterCollection p, LaneKey lane)
    {
        p.Add(new NpgsqlParameter<Guid> { TypedValue = lane.Realm.Value });
        p.Add(new NpgsqlParameter<string> { TypedValue = lane.Name });
        p.Add(new NpgsqlParameter<short> { TypedValue = (short)lane.Kind });
    }
}
