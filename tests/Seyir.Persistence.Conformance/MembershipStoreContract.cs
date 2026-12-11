using Seyir.Core.Ports;

namespace Seyir.Persistence.Conformance;

/// <summary>
/// Üyelik store sözleşmesi: heartbeat tazeleme, oturum önceliği, süre dolumu (store saatiyle), oturuma bağlı
/// ayrılma, temizlik. Süreler gerçek saatle ölçülür (PostgreSQL clock_timestamp kullanır); bu yüzden kısa ve
/// yeterince aralıklıdır.
/// </summary>
public abstract class MembershipStoreContract : IAsyncLifetime
{
    private static readonly TimeSpan Long = TimeSpan.FromMinutes(5);

    protected IMembershipStore Store { get; private set; } = null!;

    protected abstract Task<IMembershipStore> CreateStoreAsync();

    public async ValueTask InitializeAsync() => Store = await CreateStoreAsync();

    public virtual ValueTask DisposeAsync() => ValueTask.CompletedTask;

    private static MemberHeartbeat Beat(string node, Guid session, TimeSpan ttl, long sessionStart = 10, string address = "10.0.0.1:7233") =>
        new(node, address, session, sessionStart, SchemaVersion: 4, ttl);

    [Fact]
    public async Task Live_members_are_listed_in_ordinal_node_order()
    {
        foreach (string node in new[] { "node-b", "Node-c", "node-a", "nöde" })
        {
            Assert.True(await Store.HeartbeatAsync(Beat(node, Guid.NewGuid(), Long), Ct));
        }

        var live = await Store.ListLiveAsync(Ct);
        Assert.Equal(["Node-c", "node-a", "node-b", "nöde"], live.Select(m => m.NodeId)); // ordinal: büyük harf önce, ASCII dışı sonra
    }

    [Fact]
    public async Task Record_expires_by_the_store_clock()
    {
        // Kısa TTL yine de yüklü bir CI'da iki gidiş-dönüşe yetecek kadar uzun (gerçek saatli PostgreSQL).
        Assert.True(await Store.HeartbeatAsync(Beat("short", Guid.NewGuid(), TimeSpan.FromSeconds(2)), Ct));
        Assert.True(await Store.HeartbeatAsync(Beat("long", Guid.NewGuid(), Long), Ct));
        Assert.Equal(2, (await Store.ListLiveAsync(Ct)).Count);

        await AdvanceAsync(TimeSpan.FromMilliseconds(2_500));
        Assert.Equal(["long"], (await Store.ListLiveAsync(Ct)).Select(m => m.NodeId));
    }

    [Fact]
    public async Task Heartbeat_refreshes_the_record_of_the_same_session()
    {
        var session = Guid.NewGuid();
        Assert.True(await Store.HeartbeatAsync(Beat("node-a", session, Long), Ct));
        var first = Assert.Single(await Store.ListLiveAsync(Ct));
        await AdvanceAsync(TimeSpan.FromMilliseconds(20));
        Assert.True(await Store.HeartbeatAsync(Beat("node-a", session, Long, address: "10.0.0.2:7233"), Ct));

        var member = Assert.Single(await Store.ListLiveAsync(Ct));
        Assert.Equal("10.0.0.2:7233", member.Address);
        Assert.Equal(session, member.SessionId);
        Assert.Equal(4, member.SchemaVersion);
        Assert.True(member.ExpiresAt > first.ExpiresAt);
        Assert.True(member.HeartbeatAt >= first.HeartbeatAt);
    }

    [Fact]
    public async Task Older_session_cannot_overwrite_a_newer_one()
    {
        var restarted = Guid.NewGuid();
        Assert.True(await Store.HeartbeatAsync(Beat("node-a", restarted, Long, sessionStart: 200), Ct));

        Assert.False(await Store.HeartbeatAsync(Beat("node-a", Guid.NewGuid(), Long, sessionStart: 100, address: "zombie:1"), Ct));

        var member = Assert.Single(await Store.ListLiveAsync(Ct));
        Assert.Equal(restarted, member.SessionId);
        Assert.Equal("10.0.0.1:7233", member.Address);
    }

    [Fact]
    public async Task Expired_record_does_not_block_a_restart_with_an_older_clock()
    {
        // Çöken düğüm yeniden başladı ama saati geri gitmiş: eski kaydın süresi dolduysa yeni oturum yazabilir.
        Assert.True(await Store.HeartbeatAsync(Beat("node-a", Guid.NewGuid(), TimeSpan.FromMilliseconds(200), sessionStart: 500), Ct));
        await AdvanceAsync(TimeSpan.FromMilliseconds(400));

        var restarted = Guid.NewGuid();
        Assert.True(await Store.HeartbeatAsync(Beat("node-a", restarted, Long, sessionStart: 100), Ct));
        Assert.Equal(restarted, Assert.Single(await Store.ListLiveAsync(Ct)).SessionId);
    }

    [Fact]
    public async Task Leave_removes_only_the_matching_session()
    {
        var restarted = Guid.NewGuid();
        Assert.True(await Store.HeartbeatAsync(Beat("node-a", restarted, Long), Ct));

        await Store.LeaveAsync("node-a", Guid.NewGuid(), Ct); // eski oturumun geç gelen ayrılması yeni oturumu silmez
        Assert.Single(await Store.ListLiveAsync(Ct));

        await Store.LeaveAsync("node-a", restarted, Ct);
        Assert.Empty(await Store.ListLiveAsync(Ct));
    }

    [Fact]
    public async Task Prune_deletes_only_records_expired_long_enough()
    {
        Assert.True(await Store.HeartbeatAsync(Beat("old", Guid.NewGuid(), TimeSpan.FromMilliseconds(100)), Ct));
        Assert.True(await Store.HeartbeatAsync(Beat("recent", Guid.NewGuid(), Long), Ct));
        await AdvanceAsync(TimeSpan.FromMilliseconds(400));

        Assert.Equal(0, await Store.PruneAsync(TimeSpan.FromMinutes(1), Ct)); // "old" dolmuş ama yeterince önce değil
        Assert.Equal(1, await Store.PruneAsync(TimeSpan.FromMilliseconds(100), Ct));
        Assert.Equal(["recent"], (await Store.ListLiveAsync(Ct)).Select(m => m.NodeId));
    }

    /// <summary>Store saatini ilerletir: gerçek saatle beklemek (PostgreSQL) ya da sahte saati ilerletmek (SQLite).</summary>
    protected virtual Task AdvanceAsync(TimeSpan by) => Task.Delay(by, Ct);
}

/// <summary>Küme ayarları sözleşmesi: ilk yazan kazanır, sonraki öneriler kayıtlı değeri döner.</summary>
public abstract class ClusterSettingsStoreContract : IAsyncLifetime
{
    protected IClusterSettingsStore Store { get; private set; } = null!;

    protected abstract Task<IClusterSettingsStore> CreateStoreAsync();

    public async ValueTask InitializeAsync() => Store = await CreateStoreAsync();

    public virtual ValueTask DisposeAsync() => ValueTask.CompletedTask;

    [Fact]
    public async Task First_proposal_is_kept()
    {
        Assert.Equal("16", await Store.GetOrInitAsync("cell_count", "16", Ct));
        Assert.Equal("16", await Store.GetOrInitAsync("cell_count", "64", Ct));
        Assert.Equal("x", await Store.GetOrInitAsync("other", "x", Ct));
    }

    [Fact]
    public async Task Concurrent_first_proposals_agree_on_one_value()
    {
        var values = await Task.WhenAll(Enumerable.Range(1, 8).Select(i => Store.GetOrInitAsync("cell_count", $"{i}", Ct).AsTask()));
        Assert.Single(values.Distinct());
    }

    [Fact]
    public async Task Missing_setting_reads_null()
    {
        Assert.Null(await Store.GetAsync("rules", Ct));
        await Store.GetOrInitAsync("rules", "x", Ct);
        Assert.Equal("x", await Store.GetAsync("rules", Ct));
    }

    [Fact]
    public async Task Compare_and_set_writes_only_over_the_expected_value()
    {
        Assert.False(await Store.CompareAndSetAsync("rules", "a", "b", Ct)); // kayıt yok
        Assert.Null(await Store.GetAsync("rules", Ct));
        Assert.True(await Store.CompareAndSetAsync("rules", null, "a", Ct));
        Assert.False(await Store.CompareAndSetAsync("rules", null, "b", Ct));
        Assert.False(await Store.CompareAndSetAsync("rules", "x", "b", Ct));
        Assert.True(await Store.CompareAndSetAsync("rules", "a", "b", Ct));
        Assert.True(await Store.CompareAndSetAsync("rules", "b", "b", Ct)); // aynı değer de bir yazıdır
        Assert.Equal("b", await Store.GetAsync("rules", Ct));
    }

    [Theory]
    [InlineData(null)]
    [InlineData("start")]
    public async Task Concurrent_compare_and_set_has_one_winner(string? start)
    {
        if (start is not null)
        {
            await Store.GetOrInitAsync("rules", start, Ct);
        }
        var wins = await Task.WhenAll(Enumerable.Range(1, 8).Select(i => Store.CompareAndSetAsync("rules", start, $"{i}", Ct).AsTask()));
        Assert.Single(wins, w => w);
    }
}
