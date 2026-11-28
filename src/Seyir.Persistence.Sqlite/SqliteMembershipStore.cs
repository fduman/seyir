using Microsoft.Data.Sqlite;
using Seyir.Core.Ports;

namespace Seyir.Persistence.Sqlite;

/// <summary>
/// IMembershipStore'un SQLite uygulaması. SQLite tek süreçtir: veritabanı saati, store'a verilen saattir (aynı
/// dosyayı paylaşan süreç içi düğümler aynı store'u kullanır).
/// </summary>
public sealed class SqliteMembershipStore(SqliteDatabase db, TimeProvider? time = null) : IMembershipStore
{
    private readonly TimeProvider _time = time ?? TimeProvider.System;

    private long Now => _time.GetUtcNow().UtcTicks;

    public ValueTask<bool> HeartbeatAsync(MemberHeartbeat heartbeat, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrEmpty(heartbeat.NodeId);
        return db.WriteAsync(async (conn, tx, token) =>
        {
            long now = Now;
            await using var upsert = Command(conn, tx,
                "INSERT INTO cluster_member (node_id, address, session_id, session_start, schema_version, heartbeat_at, expires_at) " +
                "VALUES ($node, $address, $session, $start, $schema, $now, $expires) " +
                "ON CONFLICT (node_id) DO UPDATE SET address = excluded.address, session_id = excluded.session_id, " +
                "session_start = excluded.session_start, schema_version = excluded.schema_version, " +
                "heartbeat_at = excluded.heartbeat_at, expires_at = excluded.expires_at " +
                "WHERE cluster_member.session_start <= excluded.session_start OR cluster_member.expires_at <= $now;"); // süresi dolmuş kayıt oturum önceliğine bakılmadan alınır (düğüm saati geri gitmiş olabilir)
            upsert.Parameters.AddWithValue("$node", heartbeat.NodeId);
            upsert.Parameters.AddWithValue("$address", heartbeat.Address);
            upsert.Parameters.AddWithValue("$session", heartbeat.SessionId.ToByteArray());
            upsert.Parameters.AddWithValue("$start", heartbeat.SessionStartTicks);
            upsert.Parameters.AddWithValue("$schema", heartbeat.SchemaVersion);
            upsert.Parameters.AddWithValue("$now", now);
            upsert.Parameters.AddWithValue("$expires", now + heartbeat.Ttl.Ticks);
            return await upsert.ExecuteNonQueryAsync(token) == 1;
        }, ct);
    }

    public async ValueTask<IReadOnlyList<MemberRecord>> ListLiveAsync(CancellationToken ct)
    {
        await using var conn = await db.OpenAsync(ct);
        await using var select = Command(conn, null,
            "SELECT node_id, address, session_id, session_start, schema_version, heartbeat_at, expires_at FROM cluster_member " +
            "WHERE expires_at > $now ORDER BY node_id;"); // BINARY karşılaştırma: ordinal sıra
        select.Parameters.AddWithValue("$now", Now);
        var members = new List<MemberRecord>();
        await using var r = await select.ExecuteReaderAsync(ct);
        while (await r.ReadAsync(ct))
        {
            members.Add(new MemberRecord(r.GetString(0), r.GetString(1), new Guid((byte[])r[2]), r.GetInt64(3), r.GetInt32(4),
                new DateTimeOffset(r.GetInt64(5), TimeSpan.Zero), new DateTimeOffset(r.GetInt64(6), TimeSpan.Zero)));
        }
        return members;
    }

    public async ValueTask LeaveAsync(string nodeId, Guid sessionId, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrEmpty(nodeId);
        await db.WriteAsync(async (conn, tx, token) =>
        {
            await using var delete = Command(conn, tx, "DELETE FROM cluster_member WHERE node_id = $node AND session_id = $session;");
            delete.Parameters.AddWithValue("$node", nodeId);
            delete.Parameters.AddWithValue("$session", sessionId.ToByteArray());
            return await delete.ExecuteNonQueryAsync(token);
        }, ct);
    }

    public ValueTask<int> PruneAsync(TimeSpan expiredFor, CancellationToken ct) =>
        db.WriteAsync(async (conn, tx, token) =>
        {
            await using var delete = Command(conn, tx, "DELETE FROM cluster_member WHERE expires_at < $before;");
            delete.Parameters.AddWithValue("$before", Now - expiredFor.Ticks);
            return await delete.ExecuteNonQueryAsync(token);
        }, ct);

    private static SqliteCommand Command(SqliteConnection conn, SqliteTransaction? tx, string sql)
    {
        var command = conn.CreateCommand();
        command.Transaction = tx;
        command.CommandText = sql;
        return command;
    }
}
