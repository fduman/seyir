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
            "INSERT INTO cell_lease (cell_no, epoch, owner_token, state_blob, state_codec, state_ver) VALUES ($1, 0, $2, $3, $4, $5) ON CONFLICT (cell_no) DO NOTHING"))
        {
            insert.Parameters.Add(new NpgsqlParameter<int> { TypedValue = cell.Value });
            insert.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = Guid.Empty });
            AddBlob(insert, state);
            await insert.ExecuteNonQueryAsync(ct);
        }

        // Yarışı başka bir düğüm kazandıysa onun yazdığını döndür.
        return await ReadAsync(cell, ct) ?? throw new InvalidOperationException($"Cell {cell} vanished after insert.");
    }

    public async ValueTask<LeaseResult> UpdateAsync(CellId cell, Epoch expected, Epoch nextEpoch, Guid owner, Blob state, CancellationToken ct)
    {
        int rows;
        await using (var update = db.CreateCommand(
            "UPDATE cell_lease SET epoch = $1, owner_token = $2, state_blob = $3, state_codec = $4, state_ver = $5 WHERE cell_no = $6 AND epoch = $7"))
        {
            update.Parameters.Add(new NpgsqlParameter<long> { TypedValue = nextEpoch.Value });
            update.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = owner });
            AddBlob(update, state);
            update.Parameters.Add(new NpgsqlParameter<int> { TypedValue = cell.Value });
            update.Parameters.Add(new NpgsqlParameter<long> { TypedValue = expected.Value });
            rows = await PostgresErrors.ExecuteWriteAsync(update, ct);
        }

        if (rows == 1)
        {
            return LeaseResult.Held(nextEpoch);
        }
        var actual = await ReadAsync(cell, ct);
        return LeaseResult.Lost(actual?.Epoch ?? new Epoch(-1));
    }

    public async ValueTask<LeaseResult> AssertLeaseAsync(CellId cell, Epoch expected, Guid owner, CancellationToken ct)
    {
        var actual = await ReadAsync(cell, ct);
        return actual is { } lease && lease.Epoch == expected && lease.Owner == owner
            ? LeaseResult.Held(expected)
            : LeaseResult.Lost(actual?.Epoch ?? new Epoch(-1));
    }

    private async ValueTask<CellLease?> ReadAsync(CellId cell, CancellationToken ct)
    {
        await using var select = db.CreateCommand(
            "SELECT epoch, owner_token, state_blob, state_codec, state_ver FROM cell_lease WHERE cell_no = $1");
        select.Parameters.Add(new NpgsqlParameter<int> { TypedValue = cell.Value });
        await using var reader = await select.ExecuteReaderAsync(ct);
        if (!await reader.ReadAsync(ct))
        {
            return null;
        }
        var data = reader.GetFieldValue<byte[]>(2);
        var format = new BlobFormat((byte)reader.GetInt16(3), (ushort)reader.GetInt32(4));
        return new CellLease(cell, new Epoch(reader.GetInt64(0)), reader.GetGuid(1), new Blob(data, format));
    }

    private static void AddBlob(NpgsqlCommand command, Blob blob)
    {
        // ReadOnlyMemory<byte> Npgsql'e kopyalanmadan verilir.
        command.Parameters.Add(new NpgsqlParameter<ReadOnlyMemory<byte>> { TypedValue = blob.Data, NpgsqlDbType = NpgsqlDbType.Bytea });
        command.Parameters.Add(new NpgsqlParameter<short> { TypedValue = blob.Format.Codec });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = blob.Format.Version });
    }
}

/// <summary>
/// PostgreSQL hata eşlemesi. Yazı sunucuya gönderildikten sonra cevabı alınamazsa (zaman aşımı, bağlantı kopması,
/// iptal) commit edilip edilmediği bilinemez: <see cref="CommitOutcomeUnknownException"/>. Sunucunun bir SQLSTATE ile
/// reddettiği yazı (<see cref="PostgresException"/>) kesin olarak işlenmemiştir ve olduğu gibi yayılır.
/// Bağlantı açılamadıysa yazı hiç gönderilmemiştir; o hata da olduğu gibi yayılır.
/// </summary>
internal static class PostgresErrors
{
    public static async ValueTask<int> ExecuteWriteAsync(NpgsqlCommand command, CancellationToken ct)
    {
        try
        {
            return await command.ExecuteNonQueryAsync(ct);
        }
        catch (Exception ex) when (IsOutcomeUnknown(ex))
        {
            throw new CommitOutcomeUnknownException("PostgreSQL write outcome unknown.", ex);
        }
    }

    internal static bool IsOutcomeUnknown(Exception ex) => ex switch
    {
        PostgresException => false,                         // sunucu reddetti: işlenmedi
        NpgsqlException { InnerException: TimeoutException } => true,
        NpgsqlException { InnerException: IOException } => true,
        NpgsqlException { InnerException: System.Net.Sockets.SocketException } => true,
        OperationCanceledException => true,                 // gönderildikten sonra iptal edilmiş olabilir
        TimeoutException => true,
        _ => false,
    };
}
