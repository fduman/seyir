using Microsoft.Data.Sqlite;
using Seyir.Core.Ports;

namespace Seyir.Persistence.Sqlite;

/// <summary>INexusEndpointStore'un SQLite uygulaması; yazılar tek yazar kapısında zaten sıralıdır.</summary>
public sealed class SqliteNexusEndpointStore(SqliteDatabase db) : INexusEndpointStore
{
    public async ValueTask<long> GetVersionAsync(CancellationToken ct)
    {
        await using var conn = await db.OpenAsync(ct);
        return await VersionAsync(conn, ct);
    }

    public async ValueTask<NexusEndpointTable> ListAsync(CancellationToken ct)
    {
        await using var conn = await db.OpenAsync(ct);
        long version = await VersionAsync(conn, ct); // satırlardan önce (port sözleşmesi)
        await using var select = conn.CreateCommand();
        select.CommandText = "SELECT id, name, version, data, data_codec, data_version FROM nexus_endpoints ORDER BY id;";
        await using var reader = await select.ExecuteReaderAsync(ct);
        var rows = new List<NexusEndpointRow>();
        while (await reader.ReadAsync(ct))
        {
            rows.Add(new NexusEndpointRow(new Guid(reader.GetFieldValue<byte[]>(0), bigEndian: true), reader.GetString(1), reader.GetInt64(2),
                new Blob(reader.GetFieldValue<byte[]>(3), new BlobFormat((byte)reader.GetInt32(4), (ushort)reader.GetInt32(5)))));
        }
        return new NexusEndpointTable(version, rows);
    }

    public ValueTask<NexusEndpointWrite> CreateAsync(Guid id, string name, Blob data, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrEmpty(name);
        return db.WriteAsync(async (conn, tx, token) =>
        {
            if (await NameTakenAsync(conn, tx, id, name, token))
            {
                return new NexusEndpointWrite(NexusEndpointWriteOutcome.NameTaken, 0);
            }
            await using var insert = Command(conn, tx,
                "INSERT INTO nexus_endpoints (id, name, version, data, data_codec, data_version) VALUES ($id, $name, 1, $data, $codec, $format);", id);
            AddRow(insert.Parameters, name, data);
            await insert.ExecuteNonQueryAsync(token);
            await BumpAsync(conn, tx, token);
            return new NexusEndpointWrite(NexusEndpointWriteOutcome.Saved, 1);
        }, ct);
    }

    public ValueTask<NexusEndpointWrite> UpdateAsync(Guid id, long expectedVersion, string name, Blob data, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrEmpty(name);
        return db.WriteAsync(async (conn, tx, token) =>
        {
            await using (var select = Command(conn, tx, "SELECT version FROM nexus_endpoints WHERE id = $id;", id))
            {
                if (await select.ExecuteScalarAsync(token) is not long current)
                {
                    return new NexusEndpointWrite(NexusEndpointWriteOutcome.NotFound, 0);
                }
                if (current != expectedVersion)
                {
                    return new NexusEndpointWrite(NexusEndpointWriteOutcome.VersionMismatch, current);
                }
            }
            if (await NameTakenAsync(conn, tx, id, name, token))
            {
                return new NexusEndpointWrite(NexusEndpointWriteOutcome.NameTaken, expectedVersion);
            }
            await using var update = Command(conn, tx,
                "UPDATE nexus_endpoints SET name = $name, version = version + 1, data = $data, data_codec = $codec, data_version = $format WHERE id = $id;", id);
            AddRow(update.Parameters, name, data);
            await update.ExecuteNonQueryAsync(token);
            await BumpAsync(conn, tx, token);
            return new NexusEndpointWrite(NexusEndpointWriteOutcome.Saved, expectedVersion + 1);
        }, ct);
    }

    public ValueTask<bool> DeleteAsync(Guid id, CancellationToken ct) => db.WriteAsync(async (conn, tx, token) =>
    {
        await using var delete = Command(conn, tx, "DELETE FROM nexus_endpoints WHERE id = $id;", id);
        if (await delete.ExecuteNonQueryAsync(token) != 1)
        {
            return false;
        }
        await BumpAsync(conn, tx, token);
        return true;
    }, ct);

    private static async ValueTask<long> VersionAsync(SqliteConnection conn, CancellationToken ct)
    {
        await using var select = conn.CreateCommand();
        select.CommandText = "SELECT version FROM nexus_endpoints_version WHERE id = 1;";
        return (long)(await select.ExecuteScalarAsync(ct))!;
    }

    private static async ValueTask BumpAsync(SqliteConnection conn, SqliteTransaction tx, CancellationToken ct)
    {
        await using var bump = conn.CreateCommand();
        bump.Transaction = tx;
        bump.CommandText = "UPDATE nexus_endpoints_version SET version = version + 1 WHERE id = 1;";
        await bump.ExecuteNonQueryAsync(ct);
    }

    private static async ValueTask<bool> NameTakenAsync(SqliteConnection conn, SqliteTransaction tx, Guid id, string name, CancellationToken ct)
    {
        await using var select = Command(conn, tx, "SELECT 1 FROM nexus_endpoints WHERE name = $name AND id != $id;", id);
        select.Parameters.AddWithValue("$name", name);
        return await select.ExecuteScalarAsync(ct) is not null;
    }

    private static SqliteCommand Command(SqliteConnection conn, SqliteTransaction tx, string sql, Guid id)
    {
        var command = conn.CreateCommand();
        command.Transaction = tx;
        command.CommandText = sql;
        command.Parameters.AddWithValue("$id", id.ToByteArray(bigEndian: true)); // bayt sırası PostgreSQL uuid sırasıyla aynı
        return command;
    }

    private static void AddRow(SqliteParameterCollection p, string name, Blob data)
    {
        p.AddWithValue("$name", name);
        p.AddWithValue("$data", data.Data.ToArray());
        p.AddWithValue("$codec", (int)data.Format.Codec);
        p.AddWithValue("$format", (int)data.Format.Version);
    }
}
