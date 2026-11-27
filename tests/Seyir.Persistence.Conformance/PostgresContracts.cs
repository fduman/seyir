using Npgsql;
using Seyir.Core.Ports;
using Seyir.Persistence.Postgres;
using Testcontainers.PostgreSql;

namespace Seyir.Persistence.Conformance;

/// <summary>
/// Testlerin tamamı için tek bir PostgreSQL konteyneri; her test sınıfı kendi veritabanını açar.
/// Docker yoksa testler atlanmaz, başarısız olur: CI'da PostgreSQL her PR'da koşar.
/// </summary>
public sealed class PostgresFixture : IAsyncLifetime
{
    private readonly PostgreSqlContainer _container = new PostgreSqlBuilder().WithImage("postgres:17-alpine").Build();

    public async Task InitializeAsync() => await _container.StartAsync();

    public async Task DisposeAsync() => await _container.DisposeAsync();

    /// <summary>Boş bir veritabanı oluşturur, migration'ları uygular ve veri kaynağını döndürür.</summary>
    public async Task<NpgsqlDataSource> CreateMigratedDatabaseAsync()
    {
        string name = $"seyir_{Guid.NewGuid():N}";
        await using (var admin = NpgsqlDataSource.Create(_container.GetConnectionString()))
        await using (var create = admin.CreateCommand($"CREATE DATABASE {name}"))
        {
            await create.ExecuteNonQueryAsync();
        }

        var builder = new NpgsqlConnectionStringBuilder(_container.GetConnectionString()) { Database = name };
        var db = NpgsqlDataSource.Create(builder.ConnectionString);
        await using var conn = await db.OpenConnectionAsync();
        await using var session = new PostgresSchemaSession(conn);
        var runner = new MigrationRunner(PostgresSchema.Steps, TimeProvider.System);
        await runner.MigrateAsync(session, runner.LatestVersion, contractGateOpen: true, default);
        return db;
    }
}

[CollectionDefinition(Name)]
public sealed class PostgresCollection : ICollectionFixture<PostgresFixture>
{
    public const string Name = "postgres";
}

[Collection(PostgresCollection.Name)]
public sealed class PostgresCellLeaseStoreTests(PostgresFixture fixture) : CellLeaseStoreContract
{
    private NpgsqlDataSource? _db;

    protected override async Task<ICellLeaseStore> CreateStoreAsync()
    {
        _db = await fixture.CreateMigratedDatabaseAsync();
        return new PostgresCellLeaseStore(_db);
    }

    public override async Task DisposeAsync()
    {
        if (_db is not null)
        {
            await _db.DisposeAsync();
        }
    }
}

[Collection(PostgresCollection.Name)]
public sealed class PostgresMigrationTests(PostgresFixture fixture)
{
    [Fact]
    public async Task Migrating_twice_is_a_no_op()
    {
        await using var db = await fixture.CreateMigratedDatabaseAsync();
        await using var conn = await db.OpenConnectionAsync();
        await using var session = new PostgresSchemaSession(conn);
        var runner = new MigrationRunner(PostgresSchema.Steps, TimeProvider.System);
        var plan = await runner.MigrateAsync(session, runner.LatestVersion, contractGateOpen: true, default);
        Assert.Empty(plan.Pending);
        Assert.Equal(runner.LatestVersion, plan.CurrentVersion);
    }
}
