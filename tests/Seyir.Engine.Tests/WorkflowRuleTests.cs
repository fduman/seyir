using Google.Protobuf;
using Microsoft.Extensions.Time.Testing;
using Seyir.Core;
using Seyir.Core.Rules;
using Seyir.Core.Visibility;
using Seyir.Features.Node;
using Seyir.Persistence;
using Seyir.Persistence.Sqlite;
using Seyir.Protocol.Persistence;

namespace Seyir.Engine.Tests;

/// <summary>Workflow kuralları: koşul dili, yürürlükteki görüntü, saklama ve düğümlere yayılma.</summary>
public sealed class WorkflowRuleTests : IAsyncLifetime
{
    private static readonly RealmId Realm = new(Guid.Parse("5b2d7c8e-1f3a-4b6c-9d0e-7a8b9c0d1e2f"));
    private static readonly DateTimeOffset Now = new(2026, 12, 11, 12, 0, 0, TimeSpan.Zero);
    private SqliteDatabase _db = null!;
    private readonly FakeTimeProvider _time = new(Now);

    public async ValueTask InitializeAsync()
    {
        _db = new SqliteDatabase($"Data Source=rules-{Guid.NewGuid():N};Mode=Memory;Cache=Shared");
        await using var conn = await _db.OpenAsync(Ct);
        await using var session = new SqliteSchemaSession(conn);
        var runner = new MigrationRunner(SqliteSchema.Steps, TimeProvider.System);
        await runner.MigrateAsync(session, runner.LatestVersion, contractGateOpen: true, Ct);
    }

    public async ValueTask DisposeAsync() => await _db.DisposeAsync();

    private static RuleSubject Subject(string type = "Order", string id = "order-42", string queue = "orders", DateTimeOffset? start = null) =>
        new(Realm, type, id, queue, start ?? Now);

    // ------------------------------------------------------------------ koşul dili

    [Theory]
    [InlineData("WorkflowType = 'Order'", true)]
    [InlineData("WorkflowType = 'order'", false)]
    [InlineData("WorkflowType != 'Order'", false)]
    [InlineData("WorkflowType IN ('Invoice', 'Order')", true)]
    [InlineData("WorkflowType NOT IN ('Invoice', 'Order')", false)]
    [InlineData("WorkflowId STARTS_WITH 'order-'", true)]
    [InlineData("WorkflowId NOT STARTS_WITH 'order-'", false)]
    [InlineData("WorkflowId BETWEEN 'order-1' AND 'order-5'", true)]
    [InlineData("TaskQueue = 'orders' AND WorkflowType = 'Invoice'", false)]
    [InlineData("TaskQueue = 'orders' OR WorkflowType = 'Invoice'", true)]
    [InlineData("NOT (TaskQueue = 'orders')", false)]
    [InlineData("StartTime >= '2026-12-11T12:00:00Z'", true)]
    [InlineData("StartTime < '2026-12-11T15:00:00+03:00'", false)]
    [InlineData("StartTime BETWEEN '2026-12-11T11:00:00Z' AND '2026-12-11T13:00:00Z'", true)]
    [InlineData("StartTime > NOW() - '1h'", true)]
    [InlineData("StartTime > NOW()", false)]
    [InlineData("WorkflowType = 'Order' AND ExecutionStatus = 'Running'", true)]
    [InlineData("ExecutionStatus IN ('Completed', 'Failed')", false)]
    [InlineData("WorkflowType IS NOT NULL", true)]
    [InlineData("WorkflowType IS NULL", false)]
    public void Query_matches_like_visibility(string query, bool matches) =>
        Assert.Equal(matches, RuleMatcher.Compile(query, Now)(Subject()));

    [Theory]
    [InlineData("")]
    [InlineData("   ")]
    [InlineData("CloseTime IS NULL")]
    [InlineData("RunId = '5b2d7c8e-1f3a-4b6c-9d0e-7a8b9c0d1e2f'")]
    [InlineData("BuildIds = 'x'")]
    [InlineData("TemporalNamespaceDivision = 'x'")]
    [InlineData("CustomField = 'x'")]
    [InlineData("HistoryLength > 5")]
    [InlineData("GROUP BY ExecutionStatus")]
    [InlineData("WorkflowType = 'Order' GROUP BY ExecutionStatus")]
    [InlineData("WorkflowType = 'Order' ORDER BY StartTime")]
    [InlineData("WorkflowType =")]
    [InlineData("WorkflowType = 5")]
    public void Unsupported_queries_are_rejected(string query) =>
        Assert.Throws<VisibilityQueryException>(() => RuleMatcher.Compile(query, Now));

    // ------------------------------------------------------------------ yürürlükteki görüntü

    private static WorkflowRule Hold(string id, TimeSpan ttl, string query = "WorkflowType = 'Order'") => new()
    {
        Id = id,
        RealmId = Realm.ToString(),
        Query = query,
        Hold = true,
        CreatedAt = Google.Protobuf.WellKnownTypes.Timestamp.FromDateTimeOffset(Now),
        ExpiresAt = Google.Protobuf.WellKnownTypes.Timestamp.FromDateTimeOffset(Now + ttl),
    };

    private static WorkflowRuleSet Set(long version, params WorkflowRule[] rules) => new() { Version = version, Rules = { rules } };

    [Fact]
    public void Book_holds_matching_workflows_until_the_rule_goes()
    {
        var book = new WorkflowRuleBook(_time);
        int released = 0;
        book.Released += () => released++;
        Assert.False(book.IsLoaded);
        book.Apply(new WorkflowRuleSet());
        Assert.True(book.IsLoaded);
        Assert.False(book.HasHolds);
        Assert.Null(book.HoldOf(Subject()));

        book.Apply(Set(1, Hold("a", TimeSpan.FromHours(1))));
        Assert.Equal("a", book.HoldOf(Subject()));
        Assert.Null(book.HoldOf(Subject(type: "Invoice")));
        Assert.Null(book.HoldOf(Subject() with { Realm = new RealmId(Guid.NewGuid()) })); // kural namespace'e özel

        book.Apply(Set(2, Hold("a", TimeSpan.FromHours(2)), Hold("b", TimeSpan.FromHours(1)))); // uzatma ve yeni kural: bırakılan yok
        Assert.Equal((0, 0), (released, book.Releases));

        book.Apply(Set(1)); // geç dönen eski okuma
        Assert.Equal(2, book.Version);
        Assert.True(book.HasHolds);

        book.Apply(Set(3, Hold("b", TimeSpan.FromHours(1))));
        Assert.Equal((1, 1), (released, book.Releases));
        book.Apply(Set(4));
        Assert.Equal((2, 2), (released, book.Releases));
        Assert.Null(book.HoldOf(Subject()));
    }

    [Fact]
    public void Expired_rule_stops_holding()
    {
        var book = new WorkflowRuleBook(_time);
        book.Apply(Set(1, Hold("a", TimeSpan.FromMinutes(1)), Hold("b", TimeSpan.FromMinutes(5), "WorkflowType = 'Invoice'")));
        Assert.Equal(Now.AddMinutes(1), book.NextExpiry);
        _time.Advance(TimeSpan.FromMinutes(1));
        Assert.Null(book.HoldOf(Subject())); // süpürülmeden de etkisiz
        Assert.Equal(0, book.Releases);
        book.Expire();
        Assert.Equal(1, book.Releases);
        Assert.Equal(Now.AddMinutes(5), book.NextExpiry);
        Assert.Equal("b", book.HoldOf(Subject(type: "Invoice")));
    }

    [Fact]
    public void Rule_this_version_cannot_evaluate_matches_nothing()
    {
        var book = new WorkflowRuleBook(_time);
        var invalid = book.Apply(Set(1, Hold("a", TimeSpan.FromHours(1), "NewField = 'x'"), Hold("b", TimeSpan.FromHours(1))));
        Assert.StartsWith("a: ", Assert.Single(invalid), StringComparison.Ordinal);
        Assert.Equal("b", book.HoldOf(Subject()));
    }

    // ------------------------------------------------------------------ saklama

    private WorkflowRuleStore Store() => new(new SqliteClusterSettingsStore(_db), _time);

    private static Task<(WorkflowRule Rule, WorkflowRuleSet Set)> Create(WorkflowRuleStore store, string id = "", TimeSpan? ttl = null) =>
        store.CreateAsync(Realm, id, "", "WorkflowType = 'Order'", hold: true, blockStart: false, ttl ?? TimeSpan.FromHours(1), "reason", "me", Ct).AsTask();

    [Fact]
    public async Task Rules_are_stored_extended_and_deleted()
    {
        Assert.Equal(0, (await Store().LoadAsync(Ct)).Version);
        var (a, _) = await Create(Store());
        Assert.NotEmpty(a.Id);
        await Create(Store(), "b");
        var set = await Store().LoadAsync(Ct); // başka bir süreç (yeniden başlama) aynı kuralları okur
        Assert.Equal(2, set.Version);
        Assert.Equal([a.Id, "b"], set.Rules.Select(r => r.Id));
        Assert.Equal([1L, 2L], set.Rules.Select(r => r.Version));

        await Assert.ThrowsAsync<WorkflowRuleExistsException>(() => Create(Store(), "b"));
        var (extended, _) = await Store().ExtendAsync(Realm, "b", TimeSpan.FromHours(5), Ct);
        Assert.Equal(Now.AddHours(5), extended.ExpiresAt.ToDateTimeOffset());
        Assert.Equal(3, extended.Version);

        Assert.Equal(4, (await Store().DeleteAsync(Realm, a.Id, Ct)).Version);
        await Assert.ThrowsAsync<WorkflowRuleNotFoundException>(() => Store().DeleteAsync(Realm, a.Id, Ct).AsTask());
        await Assert.ThrowsAsync<WorkflowRuleNotFoundException>(() => Store().ExtendAsync(Realm, a.Id, TimeSpan.FromHours(1), Ct).AsTask());
    }

    [Fact]
    public async Task Expired_rules_disappear_and_cannot_be_extended()
    {
        await Create(Store(), "short", TimeSpan.FromMinutes(1));
        await Create(Store(), "long");
        _time.Advance(TimeSpan.FromMinutes(2));
        Assert.Equal(["long"], (await Store().LoadAsync(Ct)).Rules.Select(r => r.Id));
        await Assert.ThrowsAsync<WorkflowRuleNotFoundException>(() => Store().ExtendAsync(Realm, "short", TimeSpan.FromHours(1), Ct).AsTask());
        await Create(Store(), "short"); // adı yeniden kullanılabilir
    }

    [Fact]
    public async Task Invalid_rules_are_not_stored()
    {
        var store = Store();
        foreach (var ttl in new[] { TimeSpan.Zero, TimeSpan.FromDays(31), TimeSpan.FromSeconds(-1) })
        {
            await Assert.ThrowsAsync<WorkflowRuleRequestException>(() => Create(store, "x", ttl));
        }
        await Assert.ThrowsAsync<VisibilityQueryException>(() =>
            store.CreateAsync(Realm, "", "", "RunId = 'x'", true, false, TimeSpan.FromHours(1), "", "", Ct).AsTask());
        await Assert.ThrowsAsync<WorkflowRuleRequestException>(() =>
            store.CreateAsync(Realm, "", "", "WorkflowType = 'x'", false, false, TimeSpan.FromHours(1), "", "", Ct).AsTask());
        Assert.Equal(0, (await store.LoadAsync(Ct)).Version);
    }

    [Fact]
    public async Task Concurrent_changes_are_all_kept()
    {
        await Task.WhenAll(Enumerable.Range(0, 8).Select(i => Create(Store(), $"r{i}")));
        var set = await Store().LoadAsync(Ct);
        Assert.Equal(8, set.Version);
        Assert.Equal(8, set.Rules.Select(r => r.Version).Distinct().Count());
    }

    private static readonly RealmId OtherRealm = new(Guid.Parse("0c1d2e3f-4a5b-4c6d-8e7f-9a0b1c2d3e4f"));

    /// <summary>Bir sağlam kural ve üç çözülemeyen girdi: çöp bayt, bitiş zamanı olmayan kural, bu sürümün tanımadığı sorgu.</summary>
    private async Task StoreWithBrokenRulesAsync()
    {
        var set = Set(5, Hold("good", TimeSpan.FromDays(30))); // düğüm testi gerçek saatle çalışır
        set.BrokenRules.Add(new BrokenWorkflowRule { Raw = Google.Protobuf.ByteString.CopyFrom(0xFF, 0xFF, 0xFF) });
        set.BrokenRules.Add(new BrokenWorkflowRule { Raw = new WorkflowRule { Id = "no-expiry", RealmId = Realm.ToString(), Hold = true }.ToByteString() });
        var newer = Hold("newer", TimeSpan.FromHours(1), "FutureField = 'x'");
        newer.RealmId = OtherRealm.ToString();
        set.BrokenRules.Add(new BrokenWorkflowRule { Raw = newer.ToByteString() });
        Assert.True(await new SqliteClusterSettingsStore(_db).CompareAndSetAsync(WorkflowRuleStore.SettingName, null, WorkflowRuleStore.Encode(set), Ct));
    }

    [Fact]
    public async Task An_undecodable_rule_is_skipped_kept_and_can_only_be_deleted()
    {
        await StoreWithBrokenRulesAsync();
        var set = await Store().LoadAsync(Ct);
        Assert.Equal(5, set.Version);
        Assert.Equal(["good"], set.Rules.Select(r => r.Id));
        var broken = set.BrokenRules.ToDictionary(r => r.Id);
        Assert.Equal(3, broken.Count);
        string garbage = Assert.Single(broken.Keys, k => k.StartsWith("broken-", StringComparison.Ordinal));
        Assert.Equal("", broken[garbage].RealmId);
        Assert.Equal(Realm.ToString(), broken["no-expiry"].RealmId);
        Assert.Contains("FutureField", broken["newer"].Error, StringComparison.Ordinal);

        // Yazmalar bozuk girdileri ham hâlleriyle korur.
        await Create(Store(), "fresh");
        set = await Store().LoadAsync(Ct);
        Assert.Equal(["good", "fresh"], set.Rules.Select(r => r.Id));
        Assert.Equal(broken.Keys.Order(), set.BrokenRules.Select(r => r.Id).Order());
        Assert.Equal(broken["newer"].Raw, set.BrokenRules.Single(r => r.Id == "newer").Raw);

        await Assert.ThrowsAsync<WorkflowRuleExistsException>(() => Create(Store(), "no-expiry"));
        await Assert.ThrowsAsync<WorkflowRuleRequestException>(() => Store().ExtendAsync(Realm, "no-expiry", TimeSpan.FromHours(1), Ct).AsTask());
        // Namespace'i okunabilen bozuk kural yalnızca kendi namespace'inden, okunamayan her namespace'ten silinir.
        await Assert.ThrowsAsync<WorkflowRuleNotFoundException>(() => Store().DeleteAsync(Realm, "newer", Ct).AsTask());
        await Store().DeleteAsync(OtherRealm, "newer", Ct);
        await Store().DeleteAsync(OtherRealm, garbage, Ct);
        await Store().DeleteAsync(Realm, "no-expiry", Ct);
        set = await Store().LoadAsync(Ct);
        Assert.Empty(set.BrokenRules);
        Assert.Equal(["good", "fresh"], set.Rules.Select(r => r.Id));
    }

    [Fact]
    public async Task A_broken_record_frame_still_fails_the_whole_load()
    {
        Assert.True(await new SqliteClusterSettingsStore(_db).CompareAndSetAsync(WorkflowRuleStore.SettingName, null, "not base64!", Ct));
        await Assert.ThrowsAsync<FormatException>(() => Store().LoadAsync(Ct).AsTask());
    }

    [Fact]
    public async Task A_repeated_create_with_the_same_request_id_returns_the_first_rule()
    {
        var store = Store();
        var (first, set1) = await store.CreateAsync(Realm, "", "req-1", "WorkflowType = 'Order'", true, false, TimeSpan.FromHours(1), "", "", Ct);
        var (again, set2) = await store.CreateAsync(Realm, "", "req-1", "WorkflowType = 'Order'", true, false, TimeSpan.FromHours(1), "", "", Ct);
        Assert.Equal(first.Id, again.Id);
        Assert.Equal(set1.Version, set2.Version); // hiçbir şey yazılmadı
        Assert.Single((await store.LoadAsync(Ct)).Rules);

        // Başka namespace'te ya da başka kimlikle aynı istek kimliği yeni kuraldır.
        var (other, _) = await store.CreateAsync(OtherRealm, "", "req-1", "WorkflowType = 'Order'", true, false, TimeSpan.FromHours(1), "", "", Ct);
        Assert.NotEqual(first.Id, other.Id);
        var (named, _) = await store.CreateAsync(Realm, "named", "req-1", "WorkflowType = 'Order'", true, false, TimeSpan.FromHours(1), "", "", Ct);
        Assert.Equal("named", named.Id);
        Assert.Equal("named", (await store.CreateAsync(Realm, "named", "req-1", "WorkflowType = 'Order'", true, false, TimeSpan.FromHours(1), "", "", Ct)).Rule.Id);
        Assert.Equal(3, (await store.LoadAsync(Ct)).Rules.Count);
    }

    [Fact]
    public async Task Rules_of_another_namespace_are_not_found()
    {
        await Create(Store(), "mine");
        await Assert.ThrowsAsync<WorkflowRuleNotFoundException>(() => Store().ExtendAsync(OtherRealm, "mine", TimeSpan.FromHours(1), Ct).AsTask());
        await Assert.ThrowsAsync<WorkflowRuleNotFoundException>(() => Store().DeleteAsync(OtherRealm, "mine", Ct).AsTask());
        var set = await Store().LoadAsync(Ct);
        Assert.Throws<WorkflowRuleNotFoundException>(() => WorkflowRuleStore.Find(set, OtherRealm, "mine"));
        Assert.Single((await Store().LoadAsync(Ct)).Rules);
    }

    private sealed class RecordingEvents : Core.Ports.INodeEvents
    {
        public readonly System.Collections.Concurrent.ConcurrentQueue<string> Undecodable = new();

        public void WorkflowRuleUndecodable(string nodeId, string ruleId, string error) => Undecodable.Enqueue(ruleId);

        public void CellAcquired(CellId cell, Epoch epoch)
        {
        }

        public void CellLost(CellId cell, Epoch epoch)
        {
        }

        public void LeaseRenewalFailed(CellId cell, Epoch epoch, Exception? error)
        {
        }

        public void CellAcquireFailed(CellId cell, Exception error)
        {
        }

        public void MembershipChanged(string nodeId, IReadOnlyList<string> liveMembers)
        {
        }

        public void MembershipFailed(string nodeId, Exception error)
        {
        }

        public void QueueProcessorFailed(CellId cell, Core.Queues.CellQueueKind kind, int failures, Exception error)
        {
        }

        public void TaskParked(CellId cell, Core.Queues.CellQueueKind kind, Core.Queues.QueueKey key, Exception error)
        {
        }
    }

    [Fact]
    public async Task A_node_with_an_undecodable_rule_takes_cells_applies_the_others_and_reports_it_once()
    {
        await StoreWithBrokenRulesAsync();
        var events = new RecordingEvents();
        using var node = Node("node-a", events: events);
        await node.StartAsync(Ct);
        await WaitUntilAsync(() => node.Snapshot().Cells.Count(c => c.Epoch is not null) == 4);
        Assert.Equal(5, node.Snapshot().RulesVersion);
        Assert.Equal("good", node.Rules.HoldOf(Subject()));
        await Task.Delay(400, Ct); // birkaç okuma daha
        Assert.Equal(3, events.Undecodable.Count);
        await node.StopAsync(Ct);
    }

    // ------------------------------------------------------------------ düğümler

    /// <summary>İlk okumaları başarısız olan ayar deposu.</summary>
    private sealed class FailingSettings(SqliteClusterSettingsStore inner) : Core.Ports.IClusterSettingsStore
    {
        public volatile bool Fail = true;

        public ValueTask<string> GetOrInitAsync(string name, string proposed, CancellationToken ct) => inner.GetOrInitAsync(name, proposed, ct);

        public ValueTask<string?> GetAsync(string name, CancellationToken ct) =>
            Fail ? throw new InvalidOperationException("down") : inner.GetAsync(name, ct);

        public ValueTask<bool> CompareAndSetAsync(string name, string? expected, string value, CancellationToken ct) =>
            inner.CompareAndSetAsync(name, expected, value, ct);
    }

    private SeyirNode Node(string id, Core.Ports.IClusterSettingsStore? settings = null, IPeerNodes? peers = null, TimeSpan? poll = null,
        Core.Ports.INodeEvents? events = null) => new(
        new SqliteCellLeaseStore(_db), new SqliteFlowStore(_db), new SqliteJournalStore(_db), new SqliteCellQueueStore(_db),
        new SqliteLaneStore(_db), new SqliteMembershipStore(_db), settings ?? new SqliteClusterSettingsStore(_db),
        new SeyirNodeOptions
        {
            NodeId = id,
            Address = $"{id}:7233",
            CellCount = 4,
            HeartbeatInterval = TimeSpan.FromMilliseconds(100),
            ShutdownLameDuck = TimeSpan.Zero,
            RulePollInterval = poll ?? TimeSpan.FromMilliseconds(100),
        }, events, peers);

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        limit.CancelAfter(TimeSpan.FromSeconds(20));
        while (!condition())
        {
            await Task.Delay(20, limit.Token);
        }
    }

    [Fact]
    public async Task Node_owns_no_cell_until_rules_are_read()
    {
        var settings = new FailingSettings(new SqliteClusterSettingsStore(_db));
        using var node = Node("node-a", settings);
        await node.StartAsync(Ct);
        await node.LanesAsync(Ct); // bileşenler kuruldu
        await Task.Delay(500, Ct);
        Assert.False(node.Rules.IsLoaded);
        Assert.DoesNotContain(node.Snapshot().Cells, c => c.Epoch is not null);
        settings.Fail = false;
        await WaitUntilAsync(() => node.Snapshot().Cells.Count(c => c.Epoch is not null) == 4);
        Assert.Equal(0, node.Snapshot().RulesVersion);

        settings.Fail = true; // sonradan okunamaması cell'leri bıraktırmaz
        await Task.Delay(300, Ct);
        Assert.Equal(4, node.Snapshot().Cells.Count(c => c.Epoch is not null));
        await node.StopAsync(Ct);
    }

    [Fact]
    public async Task Rule_reaches_other_nodes_by_polling_and_survives_restart()
    {
        var store = new WorkflowRuleStore(new SqliteClusterSettingsStore(_db));
        using (var a = Node("node-a"))
        using (var b = Node("node-b"))
        {
            await a.StartAsync(Ct);
            await b.StartAsync(Ct);
            await WaitUntilAsync(() => a.Rules.IsLoaded && b.Rules.IsLoaded);
            var (_, set) = await store.CreateAsync(Realm, "hold", "", "WorkflowType = 'Order'", true, false, TimeSpan.FromMinutes(5), "", "", Ct);
            await a.RulesChangedAsync(set);
            Assert.Equal("hold", a.Rules.HoldOf(Subject())); // değişikliği yapan düğümde hemen
            await WaitUntilAsync(() => b.Rules.HoldOf(Subject()) == "hold");
            Assert.Equal(1, b.Snapshot().RulesVersion);
            await a.StopAsync(Ct);
            await b.StopAsync(Ct);
        }
        using var restarted = Node("node-a");
        await restarted.StartAsync(Ct);
        await WaitUntilAsync(() => restarted.Snapshot().Cells.Any(c => c.Epoch is not null));
        Assert.Equal("hold", restarted.Rules.HoldOf(Subject())); // cell sahiplenildiğinde kural zaten yürürlükte
        await restarted.StopAsync(Ct);
    }

    [Fact]
    public async Task Refresh_message_reads_rules_without_waiting_for_the_poll()
    {
        var store = new WorkflowRuleStore(new SqliteClusterSettingsStore(_db));
        using var node = Node("node-a", poll: TimeSpan.FromMinutes(10));
        await node.StartAsync(Ct);
        await WaitUntilAsync(() => node.Rules.IsLoaded);
        await Task.Delay(200, Ct);
        await store.CreateAsync(Realm, "hold", "", "WorkflowType = 'Order'", true, false, TimeSpan.FromMinutes(5), "", "", Ct);
        node.RefreshMembership(); // diğer düğümün bildirimi (NodeService.RefreshMembership)
        await WaitUntilAsync(() => node.Rules.HasHolds);

        var (_, set) = await store.ExtendAsync(Realm, "hold", TimeSpan.FromSeconds(1), Ct);
        await node.RulesChangedAsync(set); // uzak yoklamaya rağmen bitişte kendiliğinden kalkar
        await WaitUntilAsync(() => !node.Rules.HasHolds && node.Rules.Releases == 1);
        await node.StopAsync(Ct);
    }
}
