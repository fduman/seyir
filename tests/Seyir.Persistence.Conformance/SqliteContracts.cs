using Microsoft.Data.Sqlite;
using Seyir.Core.Ports;
using Seyir.Persistence;
using Seyir.Persistence.Sqlite;

namespace Seyir.Persistence.Conformance;

/// <summary>SQLite: kurulum yok, her test sınıfı kendi bellek içi veritabanını kurar.</summary>
public sealed class SqliteCellLeaseStoreTests : CellLeaseStoreContract
{
    private SqliteDatabase? _db;

    protected override async Task<ICellLeaseStore> CreateStoreAsync()
    {
        string cs = $"Data Source=seyir-{Guid.NewGuid():N};Mode=Memory;Cache=Shared";
        _db = new SqliteDatabase(cs);

        await using (var conn = await _db.OpenAsync(default))
        await using (var session = new SqliteSchemaSession(conn))
        {
            var runner = new MigrationRunner(SqliteSchema.Steps, TimeProvider.System);
            await runner.MigrateAsync(session, runner.LatestVersion, contractGateOpen: true, default);
        }
        return new SqliteCellLeaseStore(_db);
    }

    public override async Task DisposeAsync()
    {
        if (_db is not null)
        {
            await _db.DisposeAsync();
        }
    }
}

public sealed class SqliteMigrationTests
{
    [Fact]
    public async Task Migrating_twice_is_a_no_op()
    {
        await using var db = new SqliteDatabase($"Data Source=m-{Guid.NewGuid():N};Mode=Memory;Cache=Shared");
        var runner = new MigrationRunner(SqliteSchema.Steps, TimeProvider.System);

        for (int i = 0; i < 2; i++)
        {
            await using var conn = await db.OpenAsync(default);
            await using var session = new SqliteSchemaSession(conn);
            var plan = await runner.MigrateAsync(session, runner.LatestVersion, contractGateOpen: true, default);
            Assert.Equal(i == 0 ? SqliteSchema.Steps.Count : 0, plan.Pending.Count);
        }
    }

    [Fact]
    public void Schema_steps_are_contiguous_from_one()
    {
        var versions = SqliteSchema.Steps.Select(s => s.Version).ToArray();
        Assert.Equal(Enumerable.Range(1, versions.Length), versions);
    }
}
