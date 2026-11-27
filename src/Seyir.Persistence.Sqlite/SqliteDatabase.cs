using Microsoft.Data.Sqlite;

namespace Seyir.Persistence.Sqlite;

/// <summary>
/// SQLite tek yazarlıdır. Yazı transaction'ları süreç içi tek bir kapıdan geçer ve
/// BEGIN IMMEDIATE ile başlar; böylece SQLITE_BUSY yerine sıralı bekleme olur.
/// Okumalar WAL sayesinde yazıları beklemez.
/// Not: Microsoft.Data.Sqlite'ın async metotları aslında senkron çalışır. Faz 1'de yazılar tek bir yazar
/// iş parçacığına (Channel + grup commit) taşınacak; istek iş parçacıkları disk G/Ç'si için bloklanmayacak.
/// </summary>
public sealed class SqliteDatabase : IAsyncDisposable
{
    private readonly string _connectionString;
    private readonly SemaphoreSlim _writeGate = new(1, 1);
    private readonly SqliteConnection? _keepAlive;

    public SqliteDatabase(string connectionString)
    {
        _connectionString = connectionString;

        // ":memory:" paylaşımlı önbellek veritabanı, son bağlantı kapanınca silinir; testler boyunca açık tut.
        if (connectionString.Contains("Mode=Memory", StringComparison.OrdinalIgnoreCase))
        {
            _keepAlive = new SqliteConnection(connectionString);
            _keepAlive.Open();
        }
    }

    public async ValueTask<SqliteConnection> OpenAsync(CancellationToken ct)
    {
        var connection = new SqliteConnection(_connectionString);
        await connection.OpenAsync(ct).ConfigureAwait(false);
        await using var pragma = connection.CreateCommand();
        pragma.CommandText = "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA foreign_keys=ON;";
        await pragma.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        return connection;
    }

    /// <summary>Yazı işini tek yazar kapısından ve BEGIN IMMEDIATE transaction'ı içinde çalıştırır.</summary>
    public async ValueTask<T> WriteAsync<T>(Func<SqliteConnection, SqliteTransaction, CancellationToken, ValueTask<T>> work, CancellationToken ct)
    {
        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            await using var connection = await OpenAsync(ct).ConfigureAwait(false);

            // deferred: false => BEGIN IMMEDIATE; yazı kilidi transaction başında alınır.
            await using var tx = connection.BeginTransaction(deferred: false);
            T result = await work(connection, tx, ct).ConfigureAwait(false);

            // Commit iptal edilemez: süreç içi ve kısa. Böylece commit'in sonucu her zaman bilinir;
            // iptal ancak commit'ten önce etkili olur ve o durumda transaction kesin olarak geri alınır.
            await tx.CommitAsync(CancellationToken.None).ConfigureAwait(false);
            return result;
        }
        finally
        {
            _writeGate.Release();
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_keepAlive is not null)
        {
            await _keepAlive.DisposeAsync().ConfigureAwait(false);
        }
        _writeGate.Dispose();
    }
}
