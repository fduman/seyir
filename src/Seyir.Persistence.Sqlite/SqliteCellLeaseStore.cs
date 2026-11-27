using Microsoft.Data.Sqlite;
using Seyir.Core.Ports;
using Seyir.Core;

namespace Seyir.Persistence.Sqlite;

/// <summary>ICellLeaseStore'un SQLite uygulaması. Epoch kontrolü ve yazı aynı transaction'da.</summary>
public sealed class SqliteCellLeaseStore(SqliteDatabase db) : ICellLeaseStore
{
    public async ValueTask<CellLease> GetOrCreateAsync(CellId cell, Func<Blob> initialState, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(initialState);
        return await db.WriteAsync(async (conn, tx, token) =>
        {
            var existing = await ReadAsync(conn, tx, cell, token).ConfigureAwait(false);
            if (existing is not null)
            {
                return existing.Value;
            }

            var state = initialState();
            await using var insert = conn.CreateCommand();
            insert.Transaction = tx;
            insert.CommandText =
                "INSERT INTO cell_lease (cell_no, epoch, state_blob, state_codec, state_ver) VALUES ($cell, 0, $blob, $codec, $ver);";
            insert.Parameters.AddWithValue("$cell", cell.Value);
            AddBlob(insert, state);
            await insert.ExecuteNonQueryAsync(token).ConfigureAwait(false);
            return new CellLease(cell, new Epoch(0), state);
        }, ct).ConfigureAwait(false);
    }

    public async ValueTask<LeaseResult> UpdateAsync(CellId cell, Epoch expected, Epoch next, Blob state, CancellationToken ct)
    {
        return await db.WriteAsync(async (conn, tx, token) =>
        {
            await using var update = conn.CreateCommand();
            update.Transaction = tx;
            update.CommandText =
                "UPDATE cell_lease SET epoch = $next, state_blob = $blob, state_codec = $codec, state_ver = $ver " +
                "WHERE cell_no = $cell AND epoch = $expected;";
            update.Parameters.AddWithValue("$cell", cell.Value);
            update.Parameters.AddWithValue("$next", next.Value);
            update.Parameters.AddWithValue("$expected", expected.Value);
            AddBlob(update, state);
            int rows = await update.ExecuteNonQueryAsync(token).ConfigureAwait(false);
            if (rows == 1)
            {
                return LeaseResult.Held(next);
            }

            var actual = await ReadAsync(conn, tx, cell, token).ConfigureAwait(false);
            return LeaseResult.Lost(actual?.Epoch ?? new Epoch(-1));
        }, ct).ConfigureAwait(false);
    }

    public async ValueTask<LeaseResult> AssertLeaseAsync(CellId cell, Epoch expected, CancellationToken ct)
    {
        await using var conn = await db.OpenAsync(ct).ConfigureAwait(false);
        var actual = await ReadAsync(conn, null, cell, ct).ConfigureAwait(false);
        return actual is { } lease && lease.Epoch == expected
            ? LeaseResult.Held(expected)
            : LeaseResult.Lost(actual?.Epoch ?? new Epoch(-1));
    }

    private static async ValueTask<CellLease?> ReadAsync(SqliteConnection conn, SqliteTransaction? tx, CellId cell, CancellationToken ct)
    {
        await using var select = conn.CreateCommand();
        select.Transaction = tx;
        select.CommandText = "SELECT epoch, state_blob, state_codec, state_ver FROM cell_lease WHERE cell_no = $cell;";
        select.Parameters.AddWithValue("$cell", cell.Value);
        await using var reader = await select.ExecuteReaderAsync(ct).ConfigureAwait(false);
        if (!await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            return null;
        }
        var data = (byte[])reader.GetValue(1);
        var format = new BlobFormat((byte)reader.GetInt32(2), (ushort)reader.GetInt32(3));
        return new CellLease(cell, new Epoch(reader.GetInt64(0)), new Blob(data, format));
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
