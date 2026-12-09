using Microsoft.Extensions.Time.Testing;
using Seyir.Cluster.Membership;
using Seyir.Core;
using Seyir.Core.Ports;
using Seyir.Core.Queues;
using Seyir.Persistence;
using Seyir.Persistence.Sqlite;

namespace Seyir.Engine.Tests;

/// <summary>
/// Üyelik ajanı: heartbeat'ler halkayı kurar; süresi dolan üye store saatiyle düşer (düğüm saatleri karışmaz);
/// ayrılan üye hemen düşer; aynı adlı yeni süreç eskisinin yerine geçer; hata görüntüyü bozmaz ama bayatlatır.
/// </summary>
public sealed class MembershipAgentTests : IAsyncLifetime
{
    private static readonly DateTimeOffset Start = DateTimeOffset.UnixEpoch.AddYears(56);
    private readonly FakeTimeProvider _dbTime = new(Start);
    private SqliteDatabase _db = null!;
    private SqliteMembershipStore _store = null!;

    public async ValueTask InitializeAsync()
    {
        _db = new SqliteDatabase($"Data Source=members-{Guid.NewGuid():N};Mode=Memory;Cache=Shared");
        await using (var conn = await _db.OpenAsync(Ct))
        await using (var session = new SqliteSchemaSession(conn))
        {
            var runner = new MigrationRunner(SqliteSchema.Steps, TimeProvider.System);
            await runner.MigrateAsync(session, runner.LatestVersion, contractGateOpen: true, Ct);
        }
        _store = new SqliteMembershipStore(_db, _dbTime);
    }

    public async ValueTask DisposeAsync() => await _db.DisposeAsync();

    private MembershipAgent Agent(string node, TimeProvider? nodeTime = null, IMembershipStore? store = null, INodeEvents? events = null) =>
        new(store ?? _store, new MembershipOptions
        {
            NodeId = node,
            Address = $"{node}:7234",
            HeartbeatInterval = TimeSpan.FromSeconds(2),
            Ttl = TimeSpan.FromSeconds(10),
            Time = nodeTime ?? _dbTime,
            Events = events ?? NullNodeEvents.Instance,
        });

    private static string[] Nodes(MembershipView view) => [.. view.Ring.Members.Select(m => m.NodeId).Order(StringComparer.Ordinal)];

    [Fact]
    public async Task Heartbeats_build_the_same_ring_on_every_member()
    {
        var a = Agent("node-a");
        var b = Agent("node-b");
        Assert.True(await a.BeatAsync(Ct));
        Assert.Equal(["node-a"], Nodes(a.View));
        Assert.True(a.View.SelfLive);

        await b.BeatAsync(Ct);
        await a.BeatAsync(Ct);
        Assert.Equal(["node-a", "node-b"], Nodes(a.View));
        Assert.Equal(Nodes(a.View), Nodes(b.View));
        Assert.Equal(a.View.Ring.OwnerOf(new CellId(7))?.NodeId, b.View.Ring.OwnerOf(new CellId(7))?.NodeId);
    }

    [Fact]
    public async Task Skewed_node_clocks_do_not_split_the_ring()
    {
        // b'nin saati a'nınkinden bir saat ileride: canlılık store saatiyle hesaplandığı için ikisi de birbirini görür.
        var a = Agent("node-a", nodeTime: new FakeTimeProvider(Start));
        var b = Agent("node-b", nodeTime: new FakeTimeProvider(Start.AddHours(1)));
        await a.BeatAsync(Ct);
        await b.BeatAsync(Ct);
        await a.BeatAsync(Ct);

        Assert.Equal(["node-a", "node-b"], Nodes(a.View));
        Assert.Equal(["node-a", "node-b"], Nodes(b.View));
    }

    [Fact]
    public async Task Member_without_heartbeats_drops_out_after_the_ttl()
    {
        var a = Agent("node-a");
        var b = Agent("node-b");
        await b.BeatAsync(Ct);
        await a.BeatAsync(Ct);
        var before = a.View;

        _dbTime.Advance(TimeSpan.FromSeconds(9)); // b'nin kaydı hâlâ geçerli
        await a.BeatAsync(Ct);
        Assert.Same(before, a.View); // değişmeyen üyelik yeni görüntü yayımlamaz

        _dbTime.Advance(TimeSpan.FromSeconds(2)); // b'nin kaydı doldu
        var changed = a.WaitForChangeAsync(before.Version, Ct).AsTask();
        await a.BeatAsync(Ct);
        var after = await changed;
        Assert.Equal(["node-a"], Nodes(after));
        Assert.Equal(before.Version + 1, after.Version);
    }

    [Fact]
    public async Task Waiting_for_an_older_version_returns_at_once_and_waits_can_be_canceled()
    {
        var a = Agent("node-a");
        await a.BeatAsync(Ct);
        Assert.Same(a.View, await a.WaitForChangeAsync(0, Ct));

        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var wait = a.WaitForChangeAsync(a.View.Version, cancel.Token).AsTask();
        await cancel.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => wait);
    }

    [Fact]
    public async Task Leaving_removes_the_record_at_once()
    {
        var a = Agent("node-a");
        var b = Agent("node-b");
        await a.BeatAsync(Ct);
        await b.BeatAsync(Ct);

        await b.LeaveAsync();
        Assert.False(b.View.SelfLive);
        Assert.Equal(["node-a"], Nodes(b.View));

        await a.BeatAsync(Ct);
        Assert.Equal(["node-a"], Nodes(a.View)); // süre dolumu beklenmedi
    }

    [Fact]
    public async Task Restarted_process_supersedes_the_old_one()
    {
        var events = new MembershipRecorder();
        var old = Agent("node-a", events: events);
        await old.BeatAsync(Ct);
        _dbTime.Advance(TimeSpan.FromSeconds(1));
        var restarted = Agent("node-a"); // aynı ad, daha yeni oturum
        await restarted.BeatAsync(Ct);

        Assert.False(await old.BeatAsync(Ct)); // eski süreç yerine geçildiğini öğrenir
        Assert.False(old.View.SelfLive);
        Assert.IsType<MembershipSupersededException>(events.LastFailure);
        await old.LeaveAsync(); // eski oturumun ayrılması yenisini silmez

        await restarted.BeatAsync(Ct);
        Assert.True(restarted.View.SelfLive);
        Assert.Equal(restarted.SessionId, restarted.View.Ring.Members.Single().SessionId);
    }

    [Fact]
    public async Task Store_failures_keep_the_view_but_make_it_stale()
    {
        var events = new MembershipRecorder();
        var failing = new FailingStore(_store);
        var a = Agent("node-a", store: failing, events: events);
        await a.BeatAsync(Ct);
        var view = a.View;
        Assert.True(a.IsFresh);

        failing.FailList = true;
        await a.BeatAsync(Ct);
        Assert.Same(view, a.View);
        Assert.Equal(1, events.Failures);

        _dbTime.Advance(TimeSpan.FromSeconds(11));
        Assert.False(a.IsFresh); // tüketiciler bayat görüntüyle sahiplik kararı vermez
        failing.FailList = false;
        await a.BeatAsync(Ct);
        Assert.True(a.IsFresh);
    }

    [Fact]
    public async Task Run_loop_beats_until_canceled_without_leaving()
    {
        var a = Agent("node-a");
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var run = a.RunAsync(stop.Token);
        await a.WaitForChangeAsync(0, Ct).AsTask().WaitAsync(TimeSpan.FromSeconds(30), Ct); // ilk heartbeat
        await stop.CancelAsync();
        await run;

        Assert.Single(await _store.ListLiveAsync(Ct)); // kayıt kalır: düğüm önce cell'leri bırakıp sonra ayrılır
    }

    [Fact]
    public async Task Nudge_reads_the_membership_without_waiting_for_the_next_heartbeat()
    {
        var a = Agent("node-a");
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var run = a.RunAsync(stop.Token);
        await a.WaitForChangeAsync(0, Ct).AsTask().WaitAsync(TimeSpan.FromSeconds(30), Ct); // ilk heartbeat
        long version = a.View.Version;
        await Agent("node-b").BeatAsync(Ct); // b katıldı; a bunu ancak sonraki turunda görür

        a.Nudge();
        // Heartbeat aralığı (2 sn) dolmadan: yalnızca dürtü turları arasındaki kısa bekleme ilerletilir.
        var changed = a.WaitForChangeAsync(version, Ct).AsTask();
        for (int i = 0; i < 10 && !changed.IsCompleted; i++)
        {
            await Task.Delay(20, Ct);
            _dbTime.Advance(TimeSpan.FromMilliseconds(100));
        }
        var view = await changed.WaitAsync(TimeSpan.FromSeconds(30), Ct);
        Assert.Equal(["node-a", "node-b"], Nodes(view));
        await stop.CancelAsync();
        await run;
    }

    private sealed class FailingStore(IMembershipStore inner) : IMembershipStore
    {
        public bool FailList { get; set; }

        public ValueTask<bool> HeartbeatAsync(MemberHeartbeat heartbeat, CancellationToken ct) => inner.HeartbeatAsync(heartbeat, ct);

        public ValueTask<IReadOnlyList<MemberRecord>> ListLiveAsync(CancellationToken ct) =>
            FailList ? throw new InvalidOperationException("database down") : inner.ListLiveAsync(ct);

        public ValueTask LeaveAsync(string nodeId, Guid sessionId, CancellationToken ct) => inner.LeaveAsync(nodeId, sessionId, ct);

        public ValueTask<int> PruneAsync(TimeSpan expiredFor, CancellationToken ct) => inner.PruneAsync(expiredFor, ct);
    }

    private sealed class MembershipRecorder : INodeEvents
    {
        public int Failures { get; private set; }

        public Exception? LastFailure { get; private set; }

        public void CellAcquired(CellId cell, Epoch epoch)
        {
        }

        public void CellLost(CellId cell, Epoch epoch)
        {
        }

        public void CellAcquireFailed(CellId cell, Exception error)
        {
        }

        public void LeaseRenewalFailed(CellId cell, Epoch epoch, Exception? error)
        {
        }

        public void QueueProcessorFailed(CellId cell, CellQueueKind kind, int consecutiveFailures, Exception error)
        {
        }

        public void TaskParked(CellId cell, CellQueueKind kind, QueueKey key, Exception error)
        {
        }

        public void MembershipChanged(string nodeId, IReadOnlyList<string> members)
        {
        }

        public void MembershipFailed(string nodeId, Exception error)
        {
            Failures++;
            LastFailure = error;
        }
    }
}
