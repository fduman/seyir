using Npgsql;
using Seyir.Core.Ports;
using Seyir.Persistence.Postgres;
using Testcontainers.PostgreSql;

namespace Seyir.Persistence.Conformance;

/// <summary>
/// Testlerin tamamı için tek bir PostgreSQL konteyneri; her test kendi veritabanını açar.
/// Docker yoksa testler atlanmaz, başarısız olur: CI'da PostgreSQL her PR'da koşar.
/// </summary>
public sealed class PostgresFixture : IAsyncLifetime
{
    private readonly PostgreSqlContainer _container = new PostgreSqlBuilder("postgres:17-alpine").Build();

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

    [Fact]
    public async Task Notx_step_runs_outside_the_transaction_and_is_recorded()
    {
        await using var db = await fixture.CreateMigratedDatabaseAsync();
        var steps = PostgresSchema.Steps
            .Append(SqlStep.Create(PostgresSchema.Steps.Count + 1, "journal_by_version_notx",
                "CREATE INDEX CONCURRENTLY IF NOT EXISTS journal_node_by_version ON journal_node (event_version);"))
            .ToArray();

        await using (var conn = await db.OpenConnectionAsync())
        await using (var session = new PostgresSchemaSession(conn))
        {
            var plan = await new MigrationRunner(steps, TimeProvider.System).MigrateAsync(session, steps.Length, true, default);
            Assert.Single(plan.Pending);
        }

        await using var check = db.CreateCommand("SELECT count(*) FROM pg_indexes WHERE indexname = 'journal_node_by_version'");
        Assert.Equal(1L, await check.ExecuteScalarAsync());
    }

    [Fact]
    public async Task Failed_step_rolls_back_and_releases_the_lock()
    {
        await using var db = await fixture.CreateMigratedDatabaseAsync();
        var steps = PostgresSchema.Steps
            .Append(SqlStep.Create(PostgresSchema.Steps.Count + 1, "broken", "CREATE TABLE t_ok (x int); SELECT * FROM no_such_table;"))
            .ToArray();

        await using (var conn = await db.OpenConnectionAsync())
        await using (var session = new PostgresSchemaSession(conn))
        {
            await Assert.ThrowsAsync<PostgresException>(
                () => new MigrationRunner(steps, TimeProvider.System).MigrateAsync(session, steps.Length, true, default).AsTask());
        }

        await using (var exists = db.CreateCommand("SELECT to_regclass('t_ok') IS NULL"))
        {
            Assert.Equal(true, await exists.ExecuteScalarAsync()); // geri alındı
        }
        await using var relock = db.CreateCommand("SELECT pg_try_advisory_lock(6009342771593170247)");
        Assert.Equal(true, await relock.ExecuteScalarAsync());      // kilit bırakılmış
    }
}

public sealed class PostgresErrorMappingTests
{
    [Fact]
    public void Server_rejection_is_not_ambiguous() =>
        Assert.False(PostgresErrors.IsOutcomeUnknown(new PostgresException("boom", "ERROR", "ERROR", "23505")));

    [Fact]
    public void Timeout_and_cancellation_are_ambiguous()
    {
        Assert.True(PostgresErrors.IsOutcomeUnknown(new NpgsqlException("timeout", new TimeoutException())));
        Assert.True(PostgresErrors.IsOutcomeUnknown(new NpgsqlException("io", new IOException())));
        Assert.True(PostgresErrors.IsOutcomeUnknown(new OperationCanceledException()));
    }
}
