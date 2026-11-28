using Npgsql;
using Seyir.Core.Ports;

namespace Seyir.Persistence.Postgres;

/// <summary>
/// IMembershipStore'un PostgreSQL uygulaması. Bütün zamanlar <c>clock_timestamp()</c> ile veritabanında
/// hesaplanır; düğüm saatleri canlılığa karışmaz. Her işlem tek ifadedir (otomatik transaction).
/// </summary>
public sealed class PostgresMembershipStore(NpgsqlDataSource db) : IMembershipStore
{
    public async ValueTask<bool> HeartbeatAsync(MemberHeartbeat heartbeat, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrEmpty(heartbeat.NodeId);
        await using var upsert = db.CreateCommand(
            "INSERT INTO cluster_member (node_id, address, session_id, session_start, schema_version, heartbeat_at, expires_at) " +
            "VALUES ($1, $2, $3, $4, $5, clock_timestamp(), clock_timestamp() + $6) " +
            "ON CONFLICT (node_id) DO UPDATE SET address = excluded.address, session_id = excluded.session_id, " +
            "session_start = excluded.session_start, schema_version = excluded.schema_version, " +
            "heartbeat_at = excluded.heartbeat_at, expires_at = excluded.expires_at " +
            "WHERE cluster_member.session_start <= excluded.session_start OR cluster_member.expires_at <= clock_timestamp()"); // süresi dolmuş kayıt oturum önceliğine bakılmadan alınır
        upsert.Parameters.Add(new NpgsqlParameter<string> { TypedValue = heartbeat.NodeId });
        upsert.Parameters.Add(new NpgsqlParameter<string> { TypedValue = heartbeat.Address });
        upsert.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = heartbeat.SessionId });
        upsert.Parameters.Add(new NpgsqlParameter<long> { TypedValue = heartbeat.SessionStartTicks });
        upsert.Parameters.Add(new NpgsqlParameter<int> { TypedValue = heartbeat.SchemaVersion });
        upsert.Parameters.Add(new NpgsqlParameter<TimeSpan> { TypedValue = heartbeat.Ttl }); // interval
        return await upsert.ExecuteNonQueryAsync(ct) == 1;
    }

    public async ValueTask<IReadOnlyList<MemberRecord>> ListLiveAsync(CancellationToken ct)
    {
        await using var select = db.CreateCommand(
            "SELECT node_id, address, session_id, session_start, schema_version, heartbeat_at, expires_at FROM cluster_member " +
            "WHERE expires_at > clock_timestamp() ORDER BY node_id COLLATE \"C\"");
        var members = new List<MemberRecord>();
        await using var r = await select.ExecuteReaderAsync(ct);
        while (await r.ReadAsync(ct))
        {
            members.Add(new MemberRecord(r.GetString(0), r.GetString(1), r.GetGuid(2), r.GetInt64(3), r.GetInt32(4),
                r.GetFieldValue<DateTimeOffset>(5), r.GetFieldValue<DateTimeOffset>(6)));
        }
        return members;
    }

    public async ValueTask LeaveAsync(string nodeId, Guid sessionId, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrEmpty(nodeId);
        await using var delete = db.CreateCommand("DELETE FROM cluster_member WHERE node_id = $1 AND session_id = $2");
        delete.Parameters.Add(new NpgsqlParameter<string> { TypedValue = nodeId });
        delete.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = sessionId });
        await delete.ExecuteNonQueryAsync(ct);
    }

    public async ValueTask<int> PruneAsync(TimeSpan expiredFor, CancellationToken ct)
    {
        await using var delete = db.CreateCommand("DELETE FROM cluster_member WHERE expires_at < clock_timestamp() - $1");
        delete.Parameters.Add(new NpgsqlParameter<TimeSpan> { TypedValue = expiredFor });
        return await delete.ExecuteNonQueryAsync(ct);
    }
}
