using Microsoft.Data.Sqlite;
using Seyir.Persistence.Sqlite;

namespace Seyir.Engine.Tests;

/// <summary>SQLite'ın tek, açık tutulan yazı bağlantısı: hata sonrası yeniden açılır, kapanış tekrarlanabilir.</summary>
public sealed class SqliteDatabaseTests
{
    [Fact]
    public async Task Write_after_a_failed_write_succeeds_and_dispose_is_idempotent()
    {
        string path = Path.Combine(Path.GetTempPath(), $"seyir-db-{Guid.NewGuid():N}.db");
        try
        {
            var db = new SqliteDatabase($"Data Source={path}");
            await db.WriteAsync(async (c, tx, ct) => await ExecAsync(c, tx, "CREATE TABLE t (v INTEGER PRIMARY KEY)", ct), Ct);
            await db.WriteAsync(async (c, tx, ct) => await ExecAsync(c, tx, "INSERT INTO t VALUES (1)", ct), Ct);

            await Assert.ThrowsAsync<SqliteException>(async () =>
                await db.WriteAsync(async (c, tx, ct) => await ExecAsync(c, tx, "INSERT INTO t VALUES (1)", ct), Ct)); // aynı anahtar

            await db.WriteAsync(async (c, tx, ct) => await ExecAsync(c, tx, "INSERT INTO t VALUES (2)", ct), Ct);
            await using (var read = await db.OpenAsync(Ct))
            await using (var count = read.CreateCommand())
            {
                count.CommandText = "SELECT count(*) FROM t";
                Assert.Equal(2L, (long)(await count.ExecuteScalarAsync(Ct))!);
            }

            await db.DisposeAsync();
            await db.DisposeAsync();
            await Assert.ThrowsAsync<ObjectDisposedException>(async () =>
                await db.WriteAsync(async (c, tx, ct) => await ExecAsync(c, tx, "INSERT INTO t VALUES (3)", ct), Ct));
        }
        finally
        {
            SqliteConnection.ClearAllPools();
            foreach (var suffix in new[] { "", "-wal", "-shm" })
            {
                File.Delete(path + suffix);
            }
        }
    }

    private static async ValueTask<int> ExecAsync(SqliteConnection connection, SqliteTransaction tx, string sql, CancellationToken ct)
    {
        await using var command = connection.CreateCommand();
        command.Transaction = tx;
        command.CommandText = sql;
        return await command.ExecuteNonQueryAsync(ct);
    }
}
