using Microsoft.Data.Sqlite;
using Seyir.Core;
using Seyir.Core.Ports;

namespace Seyir.Persistence.Sqlite;

/// <summary>
/// ICellLeaseStore'un SQLite uygulaması. Epoch kontrolü ve yazı aynı transaction'da.
/// SQLite süreç içidir ve commit iptal edilemez (<see cref="SqliteDatabase.WriteAsync{T}"/>): commit'in sonucu,
/// süreç çökmedikçe her zaman bilinir. Bu yüzden bu adapter <see cref="CommitOutcomeUnknownException"/> atmaz.
/// </summary>
public sealed class SqliteCellLeaseStore(SqliteDatabase db) : ICellLeaseStore
{
    public async ValueTask<CellLease> GetOrCreateAsync(CellId cell, Func<Blob> initialState, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(initialState);
        return await db.WriteAsync(async (conn, tx, token) =>
        {
            var existing = await ReadAsync(conn, tx, cell, token);
            if (existing is not null)
            {
                return existing.Value;
            }

            var state = initialState();
            await using var insert = conn.CreateCommand();
            insert.Transaction = tx;
            insert.CommandText =
                "INSERT INTO cell_lease (cell_no, epoch, owner_token, state_blob, state_codec, state_ver) VALUES ($cell, 0, $owner, $blob, $codec, $ver);";
            insert.Parameters.AddWithValue("$cell", cell.Value);
            insert.Parameters.AddWithValue("$owner", Guid.Empty.ToByteArray());
            AddBlob(insert, state);
            await insert.ExecuteNonQueryAsync(token);
            return new CellLease(cell, new Epoch(0), Guid.Empty, state);
        }, ct);
    }

    public async ValueTask<LeaseResult> UpdateAsync(CellId cell, Epoch expected, Epoch nextEpoch, Guid owner, Blob state, CancellationToken ct)
    {
        return await db.WriteAsync(async (conn, tx, token) =>
        {
            await using var update = conn.CreateCommand();
            update.Transaction = tx;
            update.CommandText =
                "UPDATE cell_lease SET epoch = $next, owner_token = $owner, state_blob = $blob, state_codec = $codec, state_ver = $ver " +
                "WHERE cell_no = $cell AND epoch = $expected;";
            update.Parameters.AddWithValue("$cell", cell.Value);
            update.Parameters.AddWithValue("$next", nextEpoch.Value);
            update.Parameters.AddWithValue("$owner", owner.ToByteArray());
            update.Parameters.AddWithValue("$expected", expected.Value);
            AddBlob(update, state);
            if (await update.ExecuteNonQueryAsync(token) == 1)
            {
                return LeaseResult.Held(nextEpoch);
            }

            var actual = await ReadAsync(conn, tx, cell, token);
            return LeaseResult.Lost(actual?.Epoch ?? new Epoch(-1));
        }, ct);
    }

    public async ValueTask<LeaseResult> AssertLeaseAsync(CellId cell, Epoch expected, Guid owner, CancellationToken ct)
    {
        await using var conn = await db.OpenAsync(ct);
        var actual = await ReadAsync(conn, null, cell, ct);
        return actual is { } lease && lease.Epoch == expected && lease.Owner == owner
            ? LeaseResult.Held(expected)
            : LeaseResult.Lost(actual?.Epoch ?? new Epoch(-1));
    }

    private static async ValueTask<CellLease?> ReadAsync(SqliteConnection conn, SqliteTransaction? tx, CellId cell, CancellationToken ct)
    {
        await using var select = conn.CreateCommand();
        select.Transaction = tx;
        select.CommandText = "SELECT epoch, owner_token, state_blob, state_codec, state_ver FROM cell_lease WHERE cell_no = $cell;";
        select.Parameters.AddWithValue("$cell", cell.Value);
        await using var reader = await select.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct))
        {
            return null;
        }
        var owner = new Guid(reader.GetFieldValue<byte[]>(1));
        var data = reader.GetFieldValue<byte[]>(2);
        var format = new BlobFormat((byte)reader.GetInt32(3), (ushort)reader.GetInt32(4));
        return new CellLease(cell, new Epoch(reader.GetInt64(0)), owner, new Blob(data, format));
    }

    private static void AddBlob(SqliteCommand command, Blob blob)
    {
        // SQLite sürücüsü byte[] ister; segment tam bir dizi ise kopyalamadan geçer.
        byte[] bytes = System.Runtime.InteropServices.MemoryMarshal.TryGetArray(blob.Data, out var segment)
            && segment.Offset == 0 && segment.Count == segment.Array!.Length
                ? segment.Array
                : blob.Data.ToArray();
        command.Parameters.AddWithValue("$blob", bytes);
        command.Parameters.AddWithValue("$codec", (int)blob.Format.Codec);
        command.Parameters.AddWithValue("$ver", (int)blob.Format.Version);
    }
}
