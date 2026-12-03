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
    private SqliteConnection? _writer; // yalnızca _writeGate altında
    private bool _disposed; // yalnızca _writeGate altında
    private readonly Seyir.Core.NodeCounters _counters;

    /// <param name="counters">Yazar kapısında bekleme buraya sayılır (küme analizi); verilmezse kimse okumaz.</param>
    public SqliteDatabase(string connectionString, Seyir.Core.NodeCounters? counters = null)
    {
        _counters = counters ?? new();
        // Yabancı anahtarlar her bağlantıda: sürücü açılışta uygular (her açılışta ayrı bir PRAGMA komutu gerekmez).
        _connectionString = new SqliteConnectionStringBuilder(connectionString) { ForeignKeys = true }.ToString();

        // ":memory:" paylaşımlı önbellek veritabanı, son bağlantı kapanınca silinir; testler boyunca açık tut.
        if (connectionString.Contains("Mode=Memory", StringComparison.OrdinalIgnoreCase))
        {
            _keepAlive = new SqliteConnection(_connectionString);
            _keepAlive.Open();
            return;
        }

        // WAL kipi dosyada kalıcıdır: bir kez, ilk bağlantı (şema göçü dahil) açılmadan önce kurulur.
        using var connection = new SqliteConnection(_connectionString);
        connection.Open();
        using var wal = connection.CreateCommand();
        wal.CommandText = "PRAGMA journal_mode=WAL;";
        // Kip kurulamazsa (salt okunur dosya sistemi, başka bir sürecin kilidi) SQLite sessizce eski kipte kalır; okumalar
        // yazıları beklemeye başlar. Açılışta söyle.
        if (wal.ExecuteScalar() is not string mode || !mode.Equals("wal", StringComparison.OrdinalIgnoreCase))
        {
            throw new InvalidOperationException("SQLite database could not be switched to WAL journal mode.");
        }
    }

    /// <summary>Bağlantı (havuzdan); her açılışta PRAGMA çalıştırılmaz (WAL dosyada kalıcı, yabancı anahtarlar bağlantı dizesinde).</summary>
    public async ValueTask<SqliteConnection> OpenAsync(CancellationToken ct)
    {
        var connection = new SqliteConnection(_connectionString);
        await connection.OpenAsync(ct).ConfigureAwait(false);
        return connection;
    }

    /// <summary>
    /// Yazı işini tek yazar kapısından ve BEGIN IMMEDIATE transaction'ı içinde çalıştırır. Yazılar tek, açık tutulan bir
    /// bağlantıyı kullanır (her yazıda bağlantı açma ve PRAGMA yok); bağlantı bir hatadan sonra atılır ve sonraki yazıda
    /// yeniden açılır.
    /// </summary>
    public async ValueTask<T> WriteAsync<T>(Func<SqliteConnection, SqliteTransaction, CancellationToken, ValueTask<T>> work, CancellationToken ct)
    {
        long waitStarted = System.Diagnostics.Stopwatch.GetTimestamp();
        await _writeGate.WaitAsync(ct).ConfigureAwait(false);
        _counters.SqliteWriterWaited(System.Diagnostics.Stopwatch.GetElapsedTime(waitStarted));
        try
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            var connection = _writer ??= await OpenWriterAsync(ct).ConfigureAwait(false);
            try
            {
                // deferred: false => BEGIN IMMEDIATE; yazı kilidi transaction başında alınır.
                await using var tx = connection.BeginTransaction(deferred: false);
                T result = await work(connection, tx, ct).ConfigureAwait(false);

                // Commit iptal edilemez: süreç içi ve kısa. Böylece commit'in sonucu her zaman bilinir;
                // iptal ancak commit'ten önce etkili olur ve o durumda transaction kesin olarak geri alınır.
                await tx.CommitAsync(CancellationToken.None).ConfigureAwait(false);
                return result;
            }
            catch
            {
                // Bağlantının durumu belirsiz olabilir (yarım kalmış transaction, kapanmış dosya): bir sonraki yazı temiz başlar.
                _writer = null;
                await connection.DisposeAsync().ConfigureAwait(false);
                throw;
            }
        }
        finally
        {
            _writeGate.Release();
        }
    }

    private async ValueTask<SqliteConnection> OpenWriterAsync(CancellationToken ct)
    {
        var connection = new SqliteConnection(_connectionString);
        try
        {
            await connection.OpenAsync(ct).ConfigureAwait(false);
            await using var pragma = connection.CreateCommand();
            pragma.CommandText = "PRAGMA synchronous=NORMAL;";
            await pragma.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            return connection;
        }
        catch
        {
            await connection.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>
    /// Yazı bağlantısını kapatır; sonraki yazılar <see cref="ObjectDisposedException"/> alır. Tekrar çağrılabilir. Kapı
    /// atılmaz: kapıda bekleyen bir yazar sonsuza dek asılı kalmasın.
    /// </summary>
    public async ValueTask DisposeAsync()
    {
        await _writeGate.WaitAsync().ConfigureAwait(false);
        try
        {
            if (_disposed)
            {
                return;
            }
            _disposed = true;
            if (_writer is not null)
            {
                await _writer.DisposeAsync().ConfigureAwait(false);
                _writer = null;
            }
            if (_keepAlive is not null)
            {
                await _keepAlive.DisposeAsync().ConfigureAwait(false);
            }
        }
        finally
        {
            _writeGate.Release();
        }
    }
}
