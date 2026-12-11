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

    public async ValueTask<string?> GetAsync(string name, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrEmpty(name);
        await using var conn = await db.OpenAsync(ct);
        await using var select = conn.CreateCommand();
        select.CommandText = "SELECT value FROM cluster_setting WHERE name = $name;";
        select.Parameters.AddWithValue("$name", name);
        return (string?)await select.ExecuteScalarAsync(ct);
    }

    public ValueTask<bool> CompareAndSetAsync(string name, string? expected, string value, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrEmpty(name);
        ArgumentNullException.ThrowIfNull(value);
        return db.WriteAsync(async (conn, tx, token) =>
        {
            await using var command = conn.CreateCommand();
            command.Transaction = tx;
            command.CommandText = expected is null
                ? "INSERT INTO cluster_setting (name, value) VALUES ($name, $value) ON CONFLICT (name) DO NOTHING;"
                : "UPDATE cluster_setting SET value = $value WHERE name = $name AND value = $expected;";
            command.Parameters.AddWithValue("$name", name);
            command.Parameters.AddWithValue("$value", value);
            if (expected is not null)
            {
                command.Parameters.AddWithValue("$expected", expected);
            }
            return await command.ExecuteNonQueryAsync(token) == 1;
        }, ct);
    }
}
