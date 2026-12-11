using Npgsql;
using Seyir.Core.Ports;

namespace Seyir.Persistence.Postgres;

/// <summary>IClusterSettingsStore'un PostgreSQL uygulaması: her işlem tek ifade, yarışta ilk yazan kazanır.</summary>
public sealed class PostgresClusterSettingsStore(NpgsqlDataSource db) : IClusterSettingsStore
{
    public async ValueTask<string> GetOrInitAsync(string name, string proposed, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrEmpty(name);
        ArgumentNullException.ThrowIfNull(proposed);
        // INSERT ... DO NOTHING çakışmada satır döndürmez; o durumda mevcut değer okunur. Eşzamanlı ilk yazımda
        // ifadenin anlık görüntüsü diğer yazıyı görmeyebilir (null): ayrı bir okumayla tekrar denenir.
        await using (var command = db.CreateCommand(
            "WITH inserted AS (INSERT INTO cluster_setting (name, value) VALUES ($1, $2) ON CONFLICT (name) DO NOTHING RETURNING value) " +
            "SELECT value FROM inserted UNION ALL SELECT value FROM cluster_setting WHERE name = $1 LIMIT 1"))
        {
            command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = name });
            command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = proposed });
            if (await command.ExecuteScalarAsync(ct) is string value)
            {
                return value;
            }
        }
        await using var select = db.CreateCommand("SELECT value FROM cluster_setting WHERE name = $1");
        select.Parameters.Add(new NpgsqlParameter<string> { TypedValue = name });
        return (string?)await select.ExecuteScalarAsync(ct) ?? throw new InvalidOperationException($"Cluster setting '{name}' could not be read.");
    }

    public async ValueTask<string?> GetAsync(string name, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrEmpty(name);
        await using var select = db.CreateCommand("SELECT value FROM cluster_setting WHERE name = $1");
        select.Parameters.Add(new NpgsqlParameter<string> { TypedValue = name });
        return (string?)await select.ExecuteScalarAsync(ct);
    }

    public async ValueTask<bool> CompareAndSetAsync(string name, string? expected, string value, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrEmpty(name);
        ArgumentNullException.ThrowIfNull(value);
        await using var command = db.CreateCommand(expected is null
            ? "INSERT INTO cluster_setting (name, value) VALUES ($1, $2) ON CONFLICT (name) DO NOTHING"
            : "UPDATE cluster_setting SET value = $2 WHERE name = $1 AND value = $3");
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = name });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = value });
        if (expected is not null)
        {
            command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = expected });
        }
        return await command.ExecuteNonQueryAsync(ct) == 1;
    }
}
