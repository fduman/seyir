using Npgsql;
using Seyir.Core.Ports;

namespace Seyir.Persistence.Postgres;

/// <summary>
/// INexusEndpointStore'un PostgreSQL uygulaması. Yazı önce tablo sürümünün satırını artırır: satır kilidi bütün endpoint
/// yazılarını sıralar, sonraki okumalar (READ COMMITTED) önceki yazının sonucunu görür. Reddedilen yazı geri alınır.
/// </summary>
public sealed class PostgresNexusEndpointStore(NpgsqlDataSource db) : INexusEndpointStore
{
    public async ValueTask<long> GetVersionAsync(CancellationToken ct)
    {
        await using var select = db.CreateCommand("SELECT version FROM nexus_endpoints_version WHERE id = 1");
        return (long)(await select.ExecuteScalarAsync(ct))!;
    }

    public async ValueTask<NexusEndpointTable> ListAsync(CancellationToken ct)
    {
        long version = await GetVersionAsync(ct); // satırlardan önce (port sözleşmesi)
        await using var select = db.CreateCommand("SELECT id, name, version, data, data_codec, data_version FROM nexus_endpoints ORDER BY id");
        await using var reader = await select.ExecuteReaderAsync(ct);
        var rows = new List<NexusEndpointRow>();
        while (await reader.ReadAsync(ct))
        {
            rows.Add(new NexusEndpointRow(reader.GetGuid(0), reader.GetString(1), reader.GetInt64(2), PostgresFlowStore.ReadBlob(reader, 3)));
        }
        return new NexusEndpointTable(version, rows);
    }

    public ValueTask<NexusEndpointWrite> CreateAsync(Guid id, string name, Blob data, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrEmpty(name);
        return WriteAsync(async (conn, tx, token) =>
        {
            if (await NameTakenAsync(conn, tx, id, name, token))
            {
                return new NexusEndpointWrite(NexusEndpointWriteOutcome.NameTaken, 0);
            }
            await using var insert = new NpgsqlCommand(
                "INSERT INTO nexus_endpoints (id, name, version, data, data_codec, data_version) VALUES ($1, $2, 1, $3, $4, $5)", conn, tx);
            AddRow(insert.Parameters, id, name, data);
            await insert.ExecuteNonQueryAsync(token);
            return new NexusEndpointWrite(NexusEndpointWriteOutcome.Saved, 1);
        }, w => w.Outcome == NexusEndpointWriteOutcome.Saved, ct);
    }

    public ValueTask<NexusEndpointWrite> UpdateAsync(Guid id, long expectedVersion, string name, Blob data, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrEmpty(name);
        return WriteAsync(async (conn, tx, token) =>
        {
            await using (var select = new NpgsqlCommand("SELECT version FROM nexus_endpoints WHERE id = $1", conn, tx))
            {
                select.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = id });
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
            await using var update = new NpgsqlCommand(
                "UPDATE nexus_endpoints SET name = $2, version = version + 1, data = $3, data_codec = $4, data_version = $5 WHERE id = $1", conn, tx);
            AddRow(update.Parameters, id, name, data);
            await update.ExecuteNonQueryAsync(token);
            return new NexusEndpointWrite(NexusEndpointWriteOutcome.Saved, expectedVersion + 1);
        }, w => w.Outcome == NexusEndpointWriteOutcome.Saved, ct);
    }

    public ValueTask<bool> DeleteAsync(Guid id, CancellationToken ct) => WriteAsync(async (conn, tx, token) =>
    {
        await using var delete = new NpgsqlCommand("DELETE FROM nexus_endpoints WHERE id = $1", conn, tx);
        delete.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = id });
        return await delete.ExecuteNonQueryAsync(token) == 1;
    }, deleted => deleted, ct);

    private async ValueTask<T> WriteAsync<T>(Func<NpgsqlConnection, NpgsqlTransaction, CancellationToken, ValueTask<T>> work,
        Func<T, bool> saved, CancellationToken ct)
    {
        await using var conn = await db.OpenConnectionAsync(ct);
        await using var tx = await conn.BeginTransactionAsync(ct);
        await using (var bump = new NpgsqlCommand("UPDATE nexus_endpoints_version SET version = version + 1 WHERE id = 1", conn, tx))
        {
            await bump.ExecuteNonQueryAsync(ct);
        }
        T result = await work(conn, tx, ct);
        if (saved(result))
        {
            await tx.CommitAsync(ct);
        }
        else
        {
            await tx.RollbackAsync(ct);
        }
        return result;
    }

    private static async ValueTask<bool> NameTakenAsync(NpgsqlConnection conn, NpgsqlTransaction tx, Guid id, string name, CancellationToken ct)
    {
        await using var select = new NpgsqlCommand("SELECT 1 FROM nexus_endpoints WHERE name = $1 AND id <> $2", conn, tx);
        select.Parameters.Add(new NpgsqlParameter<string> { TypedValue = name });
        select.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = id });
        return await select.ExecuteScalarAsync(ct) is not null;
    }

    private static void AddRow(NpgsqlParameterCollection p, Guid id, string name, Blob data)
    {
        p.Add(new NpgsqlParameter<Guid> { TypedValue = id });
        p.Add(new NpgsqlParameter<string> { TypedValue = name });
        PostgresFlowStore.AddBlob(p, data);
    }
}
