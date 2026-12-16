using Npgsql;
using Seyir.Server;

namespace Seyir.Sdk.Tests;

/// <summary>Sunucunun PostgreSQL bağlantı varsayılanları; bağlantı dizesinde verilenler geçerli kalır.</summary>
public sealed class PostgresConnectionDefaultsTests
{
    [Fact]
    public void Session_reset_is_off_and_statements_are_prepared_by_default()
    {
        var built = new NpgsqlConnectionStringBuilder(SeyirHost.PostgresConnectionString("Host=db;Username=u;Maximum Pool Size=100"));
        Assert.True(built.NoResetOnClose);
        Assert.Equal(64, built.MaxAutoPrepare);
        Assert.Equal(100, built.MaxPoolSize);
        Assert.Equal("-c idle_in_transaction_session_timeout=10s", built.Options);
        Assert.Equal("db", built.Host);
    }

    [Fact]
    public void Membership_has_its_own_small_pool_whatever_the_workload_pool_is()
    {
        using var pool = SeyirHost.MembershipDataSource("Host=db;Username=u;Minimum Pool Size=20;Maximum Pool Size=100;Application Name=app");
        var built = new NpgsqlConnectionStringBuilder(pool.ConnectionString);
        Assert.Equal(SeyirHost.MembershipPoolSize, built.MaxPoolSize);
        Assert.Equal(0, built.MinPoolSize);
        Assert.True(built.NoResetOnClose);
        Assert.Equal("app", built.ApplicationName);
    }

    [Theory]
    [InlineData("Host=db;No Reset On Close=false;Max Auto Prepare=0;Options=")]
    [InlineData("Host=db;NoResetOnClose=false;MaxAutoPrepare=0;Options=")]
    public void Explicit_settings_win(string configured)
    {
        var built = new NpgsqlConnectionStringBuilder(SeyirHost.PostgresConnectionString(configured));
        Assert.False(built.NoResetOnClose);
        Assert.Equal(0, built.MaxAutoPrepare);
        Assert.True(string.IsNullOrEmpty(built.Options));
    }
}
