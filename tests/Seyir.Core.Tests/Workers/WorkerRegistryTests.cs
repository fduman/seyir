using Google.Protobuf.WellKnownTypes;
using Microsoft.Extensions.Time.Testing;
using Seyir.Core.Visibility;
using Seyir.Core.Workers;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.Worker.V1;

namespace Seyir.Core.Tests.Workers;

/// <summary>Worker heartbeat kaydı: son heartbeat geçerli, süresi dolan düşer, sorgu ve sayfalama.</summary>
public sealed class WorkerRegistryTests
{
    private static readonly RealmId Realm = new(Guid.Parse("4b0a1f63-8a77-4d4f-9a3c-5d1d8f6e2a10"));
    private static readonly DateTimeOffset T0 = new(2026, 12, 1, 12, 0, 0, TimeSpan.Zero);

    private static WorkerHeartbeat Worker(string key, string queue = "orders", WorkerStatus status = WorkerStatus.Running, string host = "h1",
        DateTimeOffset? start = null) => new()
    {
        WorkerInstanceKey = key,
        WorkerIdentity = $"id-{key}",
        TaskQueue = queue,
        SdkName = "temporal-python",
        SdkVersion = "1.37.0",
        Status = status,
        HostInfo = new WorkerHostInfo { HostName = host },
        StartTime = Timestamp.FromDateTimeOffset(start ?? T0),
    };

    [Fact]
    public void Latest_heartbeat_replaces_the_previous_and_expired_workers_drop()
    {
        var time = new FakeTimeProvider(T0);
        var registry = new WorkerRegistry(new WorkerRegistryOptions(TimeSpan.FromMinutes(5)), time);
        registry.Record(Realm, [Worker("a"), Worker("b")]);
        registry.Record(Realm, [Worker("a", status: WorkerStatus.ShuttingDown)]);
        Assert.Equal(WorkerStatus.ShuttingDown, registry.Describe(Realm, "a")!.Status);
        Assert.Equal(2, registry.Count(Realm, ""));

        time.Advance(TimeSpan.FromMinutes(3));
        registry.Record(Realm, [Worker("b")]);
        time.Advance(TimeSpan.FromMinutes(3));
        Assert.Null(registry.Describe(Realm, "a"));
        Assert.NotNull(registry.Describe(Realm, "b"));
        Assert.Equal(0, registry.Count(new RealmId(Guid.NewGuid()), ""));
    }

    [Fact]
    public void Query_filters_by_worker_fields()
    {
        var registry = new WorkerRegistry(time: new FakeTimeProvider(T0));
        registry.Record(Realm, [
            Worker("a", "orders"), Worker("b", "orders", WorkerStatus.Shutdown, host: "h2"), Worker("c", "billing", start: T0.AddHours(1)),
        ]);
        Assert.Equal(2, registry.Count(Realm, "TaskQueue = \"orders\""));
        Assert.Equal(1, registry.Count(Realm, "TaskQueue = 'orders' AND Status = 'Running'"));
        Assert.Equal(1, registry.Count(Realm, "Status = 'SHUTDOWN'"));
        Assert.Equal(2, registry.Count(Realm, "WorkerInstanceKey IN ('a', 'c')"));
        Assert.Equal(2, registry.Count(Realm, "HostName != 'h2'"));
        Assert.Equal(3, registry.Count(Realm, "SdkName STARTS_WITH 'temporal-'"));
        Assert.Equal(1, registry.Count(Realm, $"StartTime > '{T0.AddMinutes(30):O}'"));
        Assert.Equal(2, registry.Count(Realm, $"StartTime BETWEEN '{T0.AddMinutes(-1):O}' AND '{T0.AddMinutes(1):O}'"));
        Assert.Equal(1, registry.Count(Realm, "NOT TaskQueue = 'orders'"));
    }

    [Theory]
    [InlineData("Bogus = 'x'")]
    [InlineData("TaskQueue = 'x' ORDER BY StartTime")]
    [InlineData("StartTime > 'yesterday'")]
    [InlineData("TaskQueue LIKE 'x%'")]
    [InlineData("TaskQueue = ('a', 'b')")]
    [InlineData("Status > 'Running'")]
    public void Invalid_query_is_rejected(string query)
    {
        var registry = new WorkerRegistry();
        Assert.Throws<VisibilityQueryException>(() => registry.Count(Realm, query));
    }

    [Fact]
    public void List_pages_in_instance_key_order()
    {
        var registry = new WorkerRegistry(time: new FakeTimeProvider(T0));
        registry.Record(Realm, [Worker("c"), Worker("a"), Worker("b")]);
        var (first, next) = registry.List(Realm, "", 2, null);
        Assert.Equal(["a", "b"], first.Select(w => w.WorkerInstanceKey));
        Assert.Equal("b", next);
        var (second, end) = registry.List(Realm, "", 2, next);
        Assert.Equal(["c"], second.Select(w => w.WorkerInstanceKey));
        Assert.Null(end);
    }

    [Fact]
    public void Full_registry_refuses_new_workers_until_one_expires()
    {
        var time = new FakeTimeProvider(T0);
        var registry = new WorkerRegistry(new WorkerRegistryOptions(TimeSpan.FromMinutes(5), MaxWorkersPerRealm: 2), time);
        registry.Record(Realm, [Worker("a"), Worker("b")]);
        registry.Record(Realm, [Worker("c")]);
        Assert.Null(registry.Describe(Realm, "c"));
        time.Advance(TimeSpan.FromMinutes(4));
        registry.Record(Realm, [Worker("b")]);
        time.Advance(TimeSpan.FromMinutes(2)); // a düştü
        registry.Record(Realm, [Worker("c")]);
        Assert.NotNull(registry.Describe(Realm, "c"));
        Assert.Null(registry.Describe(Realm, "a"));
    }

    [Fact]
    public void Late_older_heartbeat_does_not_overwrite_shutdown()
    {
        var registry = new WorkerRegistry(time: new FakeTimeProvider(T0));
        var shutdown = Worker("a", status: WorkerStatus.Shutdown);
        shutdown.HeartbeatTime = Timestamp.FromDateTimeOffset(T0.AddSeconds(10));
        registry.Record(Realm, [shutdown]);
        var late = Worker("a");
        late.HeartbeatTime = Timestamp.FromDateTimeOffset(T0.AddSeconds(9));
        registry.Record(Realm, [late]);
        Assert.Equal(WorkerStatus.Shutdown, registry.Describe(Realm, "a")!.Status);
        registry.Record(Realm, [Worker("b", status: WorkerStatus.Shutdown)]);
        registry.Record(Realm, [Worker("b")]); // zamansız: kapanış geri alınmaz
        Assert.Equal(WorkerStatus.Shutdown, registry.Describe(Realm, "b")!.Status);
    }

    [Fact]
    public void Missing_or_invalid_times_match_no_time_condition()
    {
        var registry = new WorkerRegistry(time: new FakeTimeProvider(T0));
        var bad = Worker("bad");
        bad.StartTime = new Timestamp { Seconds = long.MaxValue };
        registry.Record(Realm, [bad, Worker("ok")]);
        Assert.Equal(1, registry.Count(Realm, $"StartTime >= '{T0.AddDays(-1):O}'"));
        Assert.Equal(0, registry.Count(Realm, $"HeartbeatTime NOT BETWEEN '{T0:O}' AND '{T0.AddDays(1):O}'"));
        Assert.Equal(2, registry.Count(Realm, "Status STARTS_WITH 'run'"));
    }

    [Fact]
    public void Sweep_removes_expired_realms()
    {
        var time = new FakeTimeProvider(T0);
        var registry = new WorkerRegistry(new WorkerRegistryOptions(TimeSpan.FromMinutes(5), SweepInterval: TimeSpan.FromSeconds(1)), time);
        registry.Record(Realm, [Worker("a")]);
        time.Advance(TimeSpan.FromMinutes(6));
        var other = new RealmId(Guid.NewGuid());
        registry.Record(other, [Worker("x")]); // süpürmeyi tetikler
        Assert.Equal(0, registry.Count(Realm, ""));
        registry.Record(Realm, [Worker("a")]); // kaldırılan namespace yeniden açılır
        Assert.Equal(1, registry.Count(Realm, ""));
    }
}
