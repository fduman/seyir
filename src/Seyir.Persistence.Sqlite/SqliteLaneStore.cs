using Microsoft.Data.Sqlite;
using Seyir.Core;
using Seyir.Core.Ports;

namespace Seyir.Persistence.Sqlite;

/// <summary>ILaneStore'un SQLite uygulaması. Yazılar ve silmeler lane epoch'unu aynı transaction'da doğrular.</summary>
public sealed class SqliteLaneStore(SqliteDatabase db) : ILaneStore
{
    public ValueTask<Epoch> AcquireAsync(LaneKey lane, CancellationToken ct) =>
        db.WriteAsync(async (conn, tx, token) =>
        {
            await using var upsert = Command(conn, tx, lane,
                "INSERT INTO lane_state (realm_id, lane_name, lane_kind, epoch) VALUES ($realm, $name, $kind, 1) " +
                "ON CONFLICT (realm_id, lane_name, lane_kind) DO UPDATE SET epoch = epoch + 1 RETURNING epoch;");
            return new Epoch((long)(await upsert.ExecuteScalarAsync(token))!);
        }, ct);

    public ValueTask<bool> AppendAsync(LaneKey lane, Epoch epoch, IReadOnlyList<LaneTask> tasks, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(tasks);
        return db.WriteAsync(async (conn, tx, token) =>
        {
            if (!await HoldsAsync(conn, tx, lane, epoch, token))
            {
                return false;
            }
            foreach (var task in tasks)
            {
                await using var insert = Command(conn, tx, lane,
                    "INSERT INTO lane_task (realm_id, lane_name, lane_kind, subqueue, pass, task_no, payload, payload_codec, payload_ver) " +
                    "VALUES ($realm, $name, $kind, $subqueue, $pass, $task, $data, $codec, $ver) ON CONFLICT DO NOTHING;");
                insert.Parameters.AddWithValue("$subqueue", task.Subqueue);
                insert.Parameters.AddWithValue("$pass", task.Pass);
                insert.Parameters.AddWithValue("$task", task.TaskNo);
                SqliteBlobs.Add(insert, task.Payload);
                await insert.ExecuteNonQueryAsync(token);
            }
            return true;
        }, ct);
    }

    public async ValueTask<IReadOnlyList<LaneTask>> ReadAsync(LaneKey lane, short subqueue, LaneCursor after, int limit, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        await using var conn = await db.OpenAsync(ct);
        await using var select = Command(conn, null, lane,
            "SELECT subqueue, pass, task_no, payload, payload_codec, payload_ver FROM lane_task " +
            "WHERE realm_id = $realm AND lane_name = $name AND lane_kind = $kind AND (subqueue, pass, task_no) > ($subqueue, $pass, $after) " +
            "ORDER BY subqueue, pass, task_no LIMIT $limit;");
        select.Parameters.AddWithValue("$subqueue", subqueue);
        select.Parameters.AddWithValue("$pass", after.Pass);
        select.Parameters.AddWithValue("$after", after.TaskNo);
        select.Parameters.AddWithValue("$limit", limit);
        var tasks = new List<LaneTask>();
        await using var r = await select.ExecuteReaderAsync(ct);
        while (await r.ReadAsync(ct))
        {
            tasks.Add(new LaneTask(r.GetInt64(2), SqliteBlobs.Read(r, 3), (short)r.GetInt64(0), r.GetInt64(1)));
        }
        return tasks;
    }

    public async ValueTask<IReadOnlyDictionary<short, long>> CountBySubqueueAsync(LaneKey lane, long limit, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        await using var conn = await db.OpenAsync(ct);
        await using var count = Command(conn, null, lane,
            "SELECT subqueue, COUNT(*) FROM (SELECT subqueue FROM lane_task " +
            "WHERE realm_id = $realm AND lane_name = $name AND lane_kind = $kind ORDER BY subqueue, pass, task_no LIMIT $limit) GROUP BY subqueue;");
        count.Parameters.AddWithValue("$limit", limit);
        var counts = new Dictionary<short, long>();
        await using var r = await count.ExecuteReaderAsync(ct);
        while (await r.ReadAsync(ct))
        {
            counts[(short)r.GetInt64(0)] = r.GetInt64(1);
        }
        return counts;
    }

    public async ValueTask<long> MaxPassAsync(LaneKey lane, short subqueue, CancellationToken ct)
    {
        await using var conn = await db.OpenAsync(ct);
        await using var select = Command(conn, null, lane,
            "SELECT pass FROM lane_task WHERE realm_id = $realm AND lane_name = $name AND lane_kind = $kind AND subqueue = $subqueue " +
            "ORDER BY pass DESC, task_no DESC LIMIT 1;");
        select.Parameters.AddWithValue("$subqueue", subqueue);
        return await select.ExecuteScalarAsync(ct) is long pass ? pass : 0;
    }

    public async ValueTask<long> CountAsync(LaneKey lane, long limit, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        await using var conn = await db.OpenAsync(ct);
        await using var count = Command(conn, null, lane,
            "SELECT COUNT(*) FROM (SELECT 1 FROM lane_task " +
            "WHERE realm_id = $realm AND lane_name = $name AND lane_kind = $kind LIMIT $limit);");
        count.Parameters.AddWithValue("$limit", limit);
        return Convert.ToInt64(await count.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture);
    }

    public ValueTask<bool> CompleteAsync(LaneKey lane, Epoch epoch, IReadOnlyCollection<LaneTaskId> tasks, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(tasks);
        return db.WriteAsync(async (conn, tx, token) =>
        {
            if (!await HoldsAsync(conn, tx, lane, epoch, token))
            {
                return false;
            }
            await using var delete = Command(conn, tx, lane,
                "DELETE FROM lane_task WHERE realm_id = $realm AND lane_name = $name AND lane_kind = $kind " +
                "AND subqueue = $subqueue AND pass = $pass AND task_no = $task;");
            var subqueue = delete.Parameters.Add("$subqueue", SqliteType.Integer);
            var pass = delete.Parameters.Add("$pass", SqliteType.Integer);
            var task = delete.Parameters.Add("$task", SqliteType.Integer);
            foreach (var id in tasks)
            {
                subqueue.Value = id.Subqueue;
                pass.Value = id.Pass;
                task.Value = id.TaskNo;
                await delete.ExecuteNonQueryAsync(token);
            }
            return true;
        }, ct);
    }

    public async ValueTask<int> DeleteRealmAsync(RealmId realm, int limit, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        return await db.WriteAsync(async (conn, tx, token) =>
        {
            int deleted = 0;
            foreach (string sql in (string[])[
                "DELETE FROM lane_state WHERE realm_id = $realm;",
                "DELETE FROM lane_task WHERE (realm_id, lane_name, lane_kind, subqueue, pass, task_no) IN "
                + "(SELECT realm_id, lane_name, lane_kind, subqueue, pass, task_no FROM lane_task WHERE realm_id = $realm LIMIT $limit);"])
            {
                await using var delete = conn.CreateCommand();
                delete.Transaction = tx;
                delete.CommandText = sql;
                delete.Parameters.AddWithValue("$realm", realm.Value.ToByteArray());
                delete.Parameters.AddWithValue("$limit", limit);
                deleted = await delete.ExecuteNonQueryAsync(token);
            }
            return deleted;
        }, ct);
    }

    private static async ValueTask<bool> HoldsAsync(SqliteConnection conn, SqliteTransaction tx, LaneKey lane, Epoch epoch, CancellationToken ct)
    {
        await using var check = Command(conn, tx, lane,
            "SELECT epoch FROM lane_state WHERE realm_id = $realm AND lane_name = $name AND lane_kind = $kind;");
        return await check.ExecuteScalarAsync(ct) is long current && current == epoch.Value;
    }

    private static SqliteCommand Command(SqliteConnection conn, SqliteTransaction? tx, LaneKey lane, string sql)
    {
        var c = conn.CreateCommand();
        c.Transaction = tx;
        c.CommandText = sql;
        c.Parameters.AddWithValue("$realm", lane.Realm.Value.ToByteArray());
        c.Parameters.AddWithValue("$name", lane.Name);
        c.Parameters.AddWithValue("$kind", (int)lane.Kind);
        return c;
    }
}
