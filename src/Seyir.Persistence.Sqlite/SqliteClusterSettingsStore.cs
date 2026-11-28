using Seyir.Core.Ports;

namespace Seyir.Persistence.Sqlite;

/// <summary>IClusterSettingsStore'un SQLite uygulaması.</summary>
public sealed class SqliteClusterSettingsStore(SqliteDatabase db) : IClusterSettingsStore
{
    public ValueTask<string> GetOrInitAsync(string name, string proposed, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrEmpty(name);
        ArgumentNullException.ThrowIfNull(proposed);
        return db.WriteAsync(async (conn, tx, token) =>
        {
            await using var insert = conn.CreateCommand();
            insert.Transaction = tx;
            insert.CommandText = "INSERT INTO cluster_setting (name, value) VALUES ($name, $value) ON CONFLICT (name) DO NOTHING;";
            insert.Parameters.AddWithValue("$name", name);
            insert.Parameters.AddWithValue("$value", proposed);
            await insert.ExecuteNonQueryAsync(token);

            await using var select = conn.CreateCommand();
            select.Transaction = tx;
            select.CommandText = "SELECT value FROM cluster_setting WHERE name = $name;";
            select.Parameters.AddWithValue("$name", name);
            return (string)(await select.ExecuteScalarAsync(token))!;
        }, ct);
    }
}
