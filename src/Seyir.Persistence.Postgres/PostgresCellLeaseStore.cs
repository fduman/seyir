using Npgsql;
using NpgsqlTypes;
using Seyir.Core;
using Seyir.Core.Ports;

namespace Seyir.Persistence.Postgres;

/// <summary>
/// ICellLeaseStore'un PostgreSQL uygulaması. Kira değişimi tek bir koşullu UPDATE'tir
/// (WHERE epoch = beklenen); satır güncellenmezse kayıttaki epoch okunup <see cref="LeaseOutcome.Lost"/> döner.
/// Flow yazıları her seferinde bu satırı güncellemez: aynı transaction'da <c>FOR SHARE</c> ile okur (Faz 1).
/// </summary>
public sealed class PostgresCellLeaseStore(NpgsqlDataSource db) : ICellLeaseStore
{
    public async ValueTask<CellLease> GetOrCreateAsync(CellId cell, Func<Blob> initialState, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(initialState);
        var existing = await ReadAsync(cell, ct);
        if (existing is not null)
        {
            return existing.Value;
        }

        var state = initialState();
        await using (var insert = db.CreateCommand(
            "INSERT INTO cell_lease (cell_no, epoch, state_blob, state_codec, state_ver) VALUES ($1, 0, $2, $3, $4) ON CONFLICT (cell_no) DO NOTHING"))
        {
            insert.Parameters.Add(new NpgsqlParameter<int> { TypedValue = cell.Value });
            AddBlob(insert, state);
            await insert.ExecuteNonQueryAsync(ct);
        }

        // Yarışı başka bir düğüm kazandıysa onun yazdığını döndür.
        return await ReadAsync(cell, ct) ?? throw new InvalidOperationException($"Cell {cell} vanished after insert.");
    }

    public async ValueTask<LeaseResult> UpdateAsync(CellId cell, Epoch expected, Epoch next, Blob state, CancellationToken ct)
    {
        await using var update = db.CreateCommand(
            "UPDATE cell_lease SET epoch = $1, state_blob = $2, state_codec = $3, state_ver = $4 WHERE cell_no = $5 AND epoch = $6");
        update.Parameters.Add(new NpgsqlParameter<long> { TypedValue = next.Value });
        AddBlob(update, state);
        update.Parameters.Add(new NpgsqlParameter<int> { TypedValue = cell.Value });
        update.Parameters.Add(new NpgsqlParameter<long> { TypedValue = expected.Value });

        if (await update.ExecuteNonQueryAsync(ct) == 1)
        {
            return LeaseResult.Held(next);
        }
        var actual = await ReadAsync(cell, ct);
        return LeaseResult.Lost(actual?.Epoch ?? new Epoch(-1));
    }

    public async ValueTask<LeaseResult> AssertLeaseAsync(CellId cell, Epoch expected, CancellationToken ct)
    {
        var actual = await ReadAsync(cell, ct);
        return actual is { } lease && lease.Epoch == expected
            ? LeaseResult.Held(expected)
            : LeaseResult.Lost(actual?.Epoch ?? new Epoch(-1));
    }

    private async ValueTask<CellLease?> ReadAsync(CellId cell, CancellationToken ct)
    {
        await using var select = db.CreateCommand("SELECT epoch, state_blob, state_codec, state_ver FROM cell_lease WHERE cell_no = $1");
        select.Parameters.Add(new NpgsqlParameter<int> { TypedValue = cell.Value });
        await using var reader = await select.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct))
        {
            return null;
        }
        var data = reader.GetFieldValue<byte[]>(1);
        var format = new BlobFormat((byte)reader.GetInt16(2), (ushort)reader.GetInt32(3));
        return new CellLease(cell, new Epoch(reader.GetInt64(0)), new Blob(data, format));
    }

    private static void AddBlob(NpgsqlCommand command, Blob blob)
    {
        // ReadOnlyMemory<byte> Npgsql'e kopyalanmadan verilir.
        command.Parameters.Add(new NpgsqlParameter<ReadOnlyMemory<byte>> { TypedValue = blob.Data, NpgsqlDbType = NpgsqlDbType.Bytea });
        command.Parameters.Add(new NpgsqlParameter<short> { TypedValue = blob.Format.Codec });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = blob.Format.Version });
    }
}
