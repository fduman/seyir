using System.Diagnostics.Metrics;
using Google.Protobuf.WellKnownTypes;
using Microsoft.Extensions.DependencyInjection;
using Seyir.Features.Diagnostics;
using Seyir.Protocol.Admin;

namespace Seyir.Sdk.Tests;

/// <summary>Küme darboğaz analizi: yük örnekleyicisi, kurallar (saf) ve yönetim servisinin AnalyzeCluster'ı gerçek bir sunucuya karşı.</summary>
public sealed class ClusterDiagnosticsTests
{
    private static ServiceProvider Metrics() => new ServiceCollection().AddMetrics().BuildServiceProvider();

    [Fact]
    public void The_monitor_reads_the_hosts_seyir_metrics_and_skips_long_polls()
    {
        using var services = Metrics();
        var factory = services.GetRequiredService<IMeterFactory>();
        using var monitor = new NodeLoadMonitor(factory);
        var meter = factory.Create("Seyir");
        var latency = meter.CreateHistogram<long>("service_latency");
        var errors = meter.CreateCounter<long>("service_errors");
        var store = meter.CreateHistogram<long>("persistence_latency");
        var parked = meter.CreateCounter<long>("task_terminal_failures");
        for (int i = 0; i < 19; i++)
        {
            latency.Record(3, new KeyValuePair<string, object?>("operation", "StartWorkflowExecution"));
        }
        latency.Record(400, new KeyValuePair<string, object?>("operation", "StartWorkflowExecution"));
        latency.Record(60_000, new KeyValuePair<string, object?>("operation", "PollWorkflowTaskQueue")); // long poll: sayılmaz
        errors.Add(2);
        store.Record(7);
        parked.Add(1);

        // Başka bir host'un (başka meter factory) Seyir meter'ı bu düğümün yüküne karışmaz.
        using var other = Metrics();
        other.GetRequiredService<IMeterFactory>().Create("Seyir").CreateCounter<long>("service_errors").Add(100);

        var sample = monitor.Collect();
        Assert.Equal(5, sample.RpcP95Ms); // 20 ölçümün 19'u ≤ 5 ms kovasında
        Assert.True(sample.RpcPerSecond > 0);
        Assert.Equal(2, sample.RpcErrors);
        Assert.Null(sample.StoreP95Ms); // tek ölçüm: p95 için yetersiz
        Assert.Equal(1, sample.ParkedTasks);
        Assert.True(sample.ThreadPoolDelayMs >= 0);
        Assert.InRange(sample.CpuPercent, 0, 100);

        var next = monitor.Collect(); // sayaçlar aralık başına sıfırlanır
        Assert.Equal((0L, 0L, (double?)null), (next.RpcErrors, next.ParkedTasks, next.RpcP95Ms));
        Assert.Equal([sample, next], monitor.Recent());
        Assert.Equal([next], monitor.Recent(1));
    }

    [Fact]
    public void The_monitor_reads_the_nodes_internal_counters()
    {
        using var services = Metrics();
        var counters = new Core.NodeCounters();
        counters.WriteTicketWaited(TimeSpan.FromSeconds(1)); // kurulumdan önceki değer aralığa girmez
        using var monitor = new NodeLoadMonitor(services.GetRequiredService<IMeterFactory>(), counters: counters);
        var empty = monitor.Collect();
        Assert.Equal((0d, 0L, (double?)null), (empty.WriteWaitAvgMs, empty.FlowCacheHits, empty.SqliteWriteWaitAvgMs));

        counters.WriteTicketWaited(TimeSpan.FromMilliseconds(10));
        counters.WriteTicketWaited(TimeSpan.FromMilliseconds(30));
        counters.FlowCacheLookup(hit: false);
        counters.FlowCacheEvicted(2, forBytes: 1);
        counters.SqliteWriterWaited(TimeSpan.FromMilliseconds(4));
        var sample = monitor.Collect();
        Assert.Equal(20, sample.WriteWaitAvgMs, 3);
        Assert.Equal((0L, 1L, 2L, 1L), (sample.FlowCacheHits, sample.FlowCacheMisses, sample.FlowCacheEvictions, sample.FlowCacheByteEvictions));
        Assert.Equal(4, sample.SqliteWriteWaitAvgMs!.Value, 3);
        Assert.Equal(0, monitor.Collect().SqliteWriteWaitAvgMs); // SQLite deposu: yazı olmayan aralıkta sıfır, boş değil
        Assert.Equal((0d, ""), (sample.QueueBehindMs, sample.QueueBehindKind)); // düğüm verilmedi
    }

    [Fact]
    public void The_monitor_counts_requests_waiting_for_a_database_connection()
    {
        using var services = Metrics();
        using var monitor = new NodeLoadMonitor(services.GetRequiredService<IMeterFactory>());
        using var npgsql = new Meter("Npgsql"); // süreç geneli: başka testlerin gerçek havuzu da ekleyebilir, alt sınıra bakılır
        var pending = npgsql.CreateUpDownCounter<int>("db.client.connection.npgsql.pending_requests"); // Npgsql 11'deki türü
        pending.Add(5_000);
        Assert.True(monitor.Collect().DbPendingRequests >= 5_000);
        Assert.True(monitor.Collect().DbPendingRequests >= 5_000); // değişim yokken de bekleyenler sürer
        pending.Add(-5_000);
        Assert.True(monitor.Collect().DbPendingRequests < 5_000);

        // Üyeliğin ayrı havuzu iş yükünün göstergelerine karışmaz.
        pending.Add(5_000, new KeyValuePair<string, object?>("db.client.connection.pool.name", NodeLoadMonitor.MembershipPool));
        Assert.True(monitor.Collect().DbPendingRequests < 5_000);
    }

    [Fact]
    public void The_monitor_keeps_the_last_ten_minutes()
    {
        using var services = Metrics();
        using var monitor = new NodeLoadMonitor(services.GetRequiredService<IMeterFactory>());
        NodeLoadSample last = null!;
        for (int i = 0; i < NodeLoadMonitor.Capacity + 5; i++)
        {
            last = monitor.Collect();
        }
        var recent = monitor.Recent();
        Assert.Equal(NodeLoadMonitor.Capacity, recent.Count);
        Assert.Same(last, recent[^1]);
    }

    private static DescribeClusterResponse Cluster(params MemberInfo[] members)
    {
        var cluster = new DescribeClusterResponse { AnsweredBy = "a", CellCount = 4 };
        cluster.Members.AddRange(members);
        for (int c = 1; c <= 4; c++)
        {
            var info = new CellInfo { Cell = c, RingOwner = "a", OwnerKnown = true };
            info.Holders.Add(new CellHolder { NodeId = "a", Epoch = 1 });
            cluster.Cells.Add(info);
        }
        return cluster;
    }

    [Fact]
    public void The_monitor_splits_schedule_to_start_by_task_type_and_keeps_the_slowest_queue()
    {
        using var services = Metrics();
        var factory = services.GetRequiredService<IMeterFactory>();
        using var monitor = new NodeLoadMonitor(factory);
        var sts = factory.Create("Seyir").CreateHistogram<double>("task_schedule_to_start_latency");
        void Record(double ms, string type, string queue) =>
            sts.Record(ms, new KeyValuePair<string, object?>("task_type", type), new KeyValuePair<string, object?>("taskqueue", queue));
        for (int i = 0; i < 10; i++)
        {
            Record(3, "Activity", "act-q");
            Record(15_000, "Workflow", "wf-q");
        }
        Record(18_000, "Workflow", "slow-q");

        var sample = monitor.Collect();
        Assert.Equal(3, sample.ActivityScheduleToStartP95Ms); // 5 ms kovası, en büyük değerle sınırlı
        Assert.Equal(18_000, sample.WorkflowTaskScheduleToStartP95Ms); // 30 sn kovası, en büyük değerle sınırlı
        Assert.Equal(("slow-q", "Workflow", 18_000.0), (sample.SlowestTaskQueue, sample.SlowestTaskType, sample.SlowestScheduleToStartMs));
        var next = monitor.Collect();
        Assert.Equal(("", 0.0, (double?)null), (next.SlowestTaskQueue, next.SlowestScheduleToStartMs, next.WorkflowTaskScheduleToStartP95Ms));
    }

    [Fact]
    public void Late_tasks_on_a_relaxed_server_point_at_the_workers_of_the_slowest_queue()
    {
        var cluster = Cluster(Healthy("a"));
        LoadSample Late(double turns, double activities = 4, double cpu = 20, double store = 15) => Sample(s =>
        {
            (s.WorkflowTaskScheduleToStartP95Ms, s.ActivityScheduleToStartP95Ms, s.CpuPercent, s.StoreP95Ms) = (turns, activities, cpu, store);
            (s.SlowestTaskQueue, s.SlowestTaskType, s.SlowestScheduleToStartMs) = ("loadgen-activity", "Workflow", turns);
        });
        Assert.Empty(Evaluate(cluster, Load("a", Late(5), Late(8), Late(30))));

        var finding = Assert.Single(ClusterRules.Evaluate(cluster, [Load("a", Late(4000), Late(12_000), Late(18_000))]));
        Assert.Equal(("node.schedule_to_start_high", "Workflow task'ları worker'a geç veriliyor", "loadgen-activity"),
            (finding.Code, finding.Title, finding.TaskQueue));
        Assert.Contains("Sunucu rahat", finding.Recommendation, StringComparison.Ordinal);
        Assert.Contains("MaxConcurrentWorkflowTaskPolls", finding.Recommendation, StringComparison.Ordinal);
        Assert.Contains(finding.Evidence, e => e.Signal == "en geç verilen" && e.Value.StartsWith("loadgen-activity (Workflow)", StringComparison.Ordinal));

        // Sunucu da yüklüyse worker'ı suçlamaz; activity'ler de geç kalıyorsa ikisini birden söyler.
        var busy = ClusterRules.Evaluate(cluster, [Load("a", Late(4000, 2000, store: 500), Late(5000, 3000, store: 600), Late(6000, 2500, store: 700))]);
        var late = Assert.Single(busy, f => f.Code == "node.schedule_to_start_high");
        Assert.Equal("Workflow task'ları ve activity'ler worker'a geç veriliyor", late.Title);
        Assert.Contains("Sunucu da yüklü", late.Recommendation, StringComparison.Ordinal);
        Assert.Contains(busy, f => f.Code == "node.store_slow");

        // Türü ayırmayan eski düğüm: toplam değerle değerlendirilir.
        var old = Assert.Single(ClusterRules.Evaluate(cluster, [Load("a", Sample(s => s.ScheduleToStartP95Ms = 2000), Sample(s => s.ScheduleToStartP95Ms = 3000))]));
        Assert.Equal("Görevler worker'a geç veriliyor", old.Title);
    }

    private static MemberInfo Healthy(string id) => new()
    {
        NodeId = id, Address = $"{id}:1", Reachability = Reachability.Reachable, Ready = true, MembershipFresh = true, Listed = true, CellCount = 4,
    };

    private static LoadSample Sample(Action<LoadSample>? set = null)
    {
        var s = new LoadSample { Time = Timestamp.FromDateTimeOffset(DateTimeOffset.UnixEpoch), Interval = Duration.FromTimeSpan(TimeSpan.FromSeconds(5)) };
        set?.Invoke(s);
        return s;
    }

    private static NodeLoad Load(string id, params LoadSample[] samples)
    {
        var load = new NodeLoad { NodeId = id, Observed = true };
        load.Samples.AddRange(samples);
        return load;
    }

    private static List<(string Code, FindingSeverity Severity)> Evaluate(DescribeClusterResponse cluster, params NodeLoad[] loads) =>
        [.. ClusterRules.Evaluate(cluster, loads).Select(f => (f.Code, f.Severity))];

    [Fact]
    public void A_healthy_cluster_has_no_findings()
    {
        Assert.Empty(Evaluate(Cluster(Healthy("a")), Load("a", Sample(), Sample(), Sample())));
    }

    [Fact]
    public void Load_rules_need_the_condition_in_most_of_the_window()
    {
        var cluster = Cluster(Healthy("a"));
        LoadSample Starved(double ms) => Sample(s => s.ThreadPoolDelayMs = ms);
        Assert.Empty(Evaluate(cluster, Load("a", Starved(0), Starved(0), Starved(500)))); // tek sıçrama
        Assert.Equal([("node.thread_pool_starved", FindingSeverity.Warning)], Evaluate(cluster, Load("a", Starved(0), Starved(500), Starved(200))));
        Assert.Equal([("node.thread_pool_starved", FindingSeverity.Critical)], Evaluate(cluster, Load("a", Starved(1500), Starved(500), Starved(2000))));
        // Pencere son üç örnektir: eski bir tıkanma bulgu üretmez.
        Assert.Empty(Evaluate(cluster, Load("a", Starved(5000), Starved(5000), Starved(0), Starved(0), Starved(0))));
        var finding = Assert.Single(ClusterRules.Evaluate(cluster, [Load("a", Starved(0), Starved(500), Starved(200))]));
        Assert.Equal(("a", "Düğüm a"), (finding.NodeId, finding.Scope));
    }

    [Fact]
    public void Database_pool_store_and_queue_signals_are_reported()
    {
        var cluster = Cluster(Healthy("a"));
        LoadSample Pool(double used, long timeouts = 0) => Sample(s =>
        {
            (s.DbConnectionsUsed, s.DbConnectionsMax, s.DbPendingRequests, s.DbTimeouts) = (used, 20, used >= 20 ? 5 : 0, timeouts);
        });
        Assert.Empty(Evaluate(cluster, Load("a", Pool(5), Pool(10), Pool(12))));
        Assert.Equal([("node.db_pool_exhausted", FindingSeverity.Warning)], Evaluate(cluster, Load("a", Pool(5), Pool(20), Pool(20))));
        Assert.Equal([("node.db_pool_exhausted", FindingSeverity.Critical)], Evaluate(cluster, Load("a", Pool(20), Pool(20, timeouts: 3), Pool(20))));

        Assert.Equal([("node.store_slow", FindingSeverity.Critical)],
            Evaluate(cluster, Load("a", Sample(s => s.StoreP95Ms = 2000), Sample(s => s.StoreP95Ms = 1000), Sample())));
        // Park edilen task bütün örneklerde aranır (elle müdahale bekler); kuyruk hatası pencerede.
        var codes = Evaluate(cluster, Load("a", Sample(s => s.ParkedTasks = 1), Sample(), Sample(), Sample(), Sample(s => s.TaskErrors = 2)));
        Assert.Equal([("node.tasks_parked", FindingSeverity.Critical), ("node.task_errors", FindingSeverity.Warning)], codes);
    }

    [Fact]
    public void Queue_write_sqlite_and_cache_signals_are_reported()
    {
        var cluster = Cluster(Healthy("a"));
        LoadSample Behind(double ms) => Sample(s => (s.QueueBehindMs, s.QueueBehindKind, s.QueueBehindCell) = (ms, "alarm", 3));
        Assert.Empty(Evaluate(cluster, Load("a", Behind(10), Behind(4000), Behind(20))));
        var finding = Assert.Single(ClusterRules.Evaluate(cluster, [Load("a", Behind(10), Behind(6000), Behind(9000))]));
        Assert.Equal(("node.queue_behind", FindingSeverity.Warning), (finding.Code, finding.Severity));
        Assert.Contains("timer", finding.Detail, StringComparison.Ordinal);
        Assert.Equal([("node.queue_behind", FindingSeverity.Critical)], Evaluate(cluster, Load("a", Behind(70_000), Behind(75_000), Behind(80_000))));

        Assert.Equal([("node.write_wait", FindingSeverity.Warning)],
            Evaluate(cluster, Load("a", Sample(s => (s.WriteWaits, s.WriteWaitAvgMs) = (12, 30)), Sample(s => s.SlowWriteWaits = 6), Sample())));
        Assert.Empty(Evaluate(cluster, Load("a", Sample(s => (s.WriteWaits, s.WriteWaitAvgMs) = (2, 300)), Sample(s => (s.WriteWaits, s.WriteWaitAvgMs) = (3, 300)), Sample()))); // birkaç yazının beklemesi gürültü
        Assert.Equal([("node.sqlite_writer_busy", FindingSeverity.Warning)],
            Evaluate(cluster, Load("a", Sample(s => s.SqliteWriteWaitAvgMs = 25), Sample(s => s.SqliteWriteWaitAvgMs = 40), Sample(s => s.SqliteWriteWaitAvgMs = 1))));

        LoadSample Cache(long hits, long misses, long evictions) => Sample(s => (s.FlowCacheHits, s.FlowCacheMisses, s.FlowCacheEvictions) = (hits, misses, evictions));
        Assert.Empty(Evaluate(cluster, Load("a", Cache(10, 30, 0), Cache(10, 30, 0), Cache(10, 30, 0)))); // atma yok: ilk yükleme
        Assert.Empty(Evaluate(cluster, Load("a", Cache(90, 5, 1), Cache(90, 5, 1), Cache(90, 5, 1)))); // ıska az
        Assert.Equal([("node.flow_cache_churn", FindingSeverity.Warning)], Evaluate(cluster, Load("a", Cache(30, 20, 10), Cache(30, 20, 10), Cache(30, 20, 0))));
        // Öneri, atmaların çoğunun hangi sınırdan olduğuna göre.
        string Advice(long forBytes) => Assert.Single(ClusterRules.Evaluate(cluster, [Load("a", Enumerable.Repeat(0, 3).Select(_ =>
        {
            var sample = Cache(30, 20, 10);
            sample.FlowCacheByteEvictions = forBytes;
            return sample;
        }).ToArray())])).Recommendation;
        Assert.Contains("MaxCachedFlows", Advice(2), StringComparison.Ordinal);
        Assert.Contains("MaxCachedMegabytes", Advice(8), StringComparison.Ordinal);
    }

    [Fact]
    public void Membership_and_cell_problems_are_reported()
    {
        var down = new MemberInfo { NodeId = "b", Address = "b:1", Reachability = Reachability.Unreachable, UnreachableDetail = "Unavailable" };
        var stale = Healthy("c");
        stale.MembershipFresh = false;
        var cluster = Cluster(Healthy("a"), down, stale);
        cluster.Cells[1].Holders.Clear(); // sahipsiz
        cluster.Cells[2].Holders.Add(new CellHolder { NodeId = "c", Epoch = 2 }); // çakışma
        var findings = Evaluate(cluster, Load("a"), new NodeLoad { NodeId = "b", Error = "Düğüme ulaşılamadı." }, Load("c"));
        Assert.Equal(("cluster.node_unreachable", FindingSeverity.Critical), findings[0]);
        Assert.Contains(("cluster.membership_stale", FindingSeverity.Warning), findings);
        Assert.Contains(("cluster.cells_unheld", FindingSeverity.Warning), findings);
        Assert.Contains(("cluster.cells_contested", FindingSeverity.Warning), findings);
        Assert.DoesNotContain(findings, f => f.Code == "node.load_unobserved"); // ulaşılamayan düğümün yükü ayrı bulgu değil
    }

    [Fact]
    public async Task Shared_results_are_reused_briefly_and_failures_are_not()
    {
        var time = new ManualTime();
        var cache = new ResultCache<int>(TimeSpan.FromSeconds(2), time);
        int runs = 0;
        var gate = new TaskCompletionSource();
        async Task<int> Work()
        {
            Interlocked.Increment(ref runs);
            await gate.Task;
            return runs;
        }
        var first = cache.GetAsync("k", Work, CancellationToken.None);
        var second = cache.GetAsync("k", Work, CancellationToken.None); // süren iş paylaşılır
        gate.SetResult();
        Assert.Equal((1, 1), (await first, await second));
        Assert.Equal(1, await cache.GetAsync("k", Work, CancellationToken.None)); // süresi içinde yeniden kullanılır
        time.Now += TimeSpan.FromSeconds(3).Ticks * TimeProvider.System.TimestampFrequency / TimeSpan.TicksPerSecond;
        Assert.Equal(2, await cache.GetAsync("k", Work, CancellationToken.None)); // süresi geçince yeniden

        await Assert.ThrowsAsync<InvalidOperationException>(() => cache.GetAsync("bad", () => throw new InvalidOperationException(), CancellationToken.None));
        Assert.Equal(7, await cache.GetAsync("bad", () => Task.FromResult(7), CancellationToken.None)); // hata paylaşılmaz

        using var canceled = new CancellationTokenSource();
        var slow = new TaskCompletionSource<int>();
        var waiting = cache.GetAsync("slow", () => slow.Task, canceled.Token);
        canceled.Cancel(); // çağıranın iptali yalnızca kendi beklemesini keser
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => waiting);
        slow.SetResult(5);
        Assert.Equal(5, await cache.GetAsync("slow", () => Task.FromResult(0), CancellationToken.None));
    }

    [Fact]
    public async Task Diagnostics_beyond_the_limit_are_rejected_without_waiting()
    {
        using var limits = new DiagnosticsLimits();
        var hold = new TaskCompletionSource<int>();
        var running = Enumerable.Range(0, DiagnosticsLimits.MaxConcurrent).Select(_ => limits.RunAsync(() => hold.Task)).ToList();
        var rejected = await Assert.ThrowsAsync<Grpc.Core.RpcException>(() => limits.RunAsync(() => Task.FromResult(1)));
        Assert.Equal(Grpc.Core.StatusCode.ResourceExhausted, rejected.StatusCode);
        hold.SetResult(1);
        await Task.WhenAll(running);
        Assert.Equal(2, await limits.RunAsync(() => Task.FromResult(2))); // yer açılınca çalışır
    }

    [Fact]
    public async Task The_admin_service_analyzes_the_cluster_through_the_api()
    {
        await using var server = await TestServer.StartAsync();
        server.Services.GetRequiredService<NodeLoadMonitor>().Collect();
        using var channel = server.OpenChannel();
        var admin = new AdminService.AdminServiceClient(channel);
        var analysis = await admin.AnalyzeClusterAsync(new AnalyzeClusterRequest(), cancellationToken: TestContext.Current.CancellationToken);
        var node = Assert.Single(analysis.Nodes);
        Assert.Equal(analysis.AnsweredBy, node.NodeId);
        Assert.True(node.Observed);
        Assert.NotEmpty(node.Samples);
        Assert.True(node.Samples[^1].HasHttpConnections); // Kestrel meter'ı bu host'unki
        Assert.True(node.Samples[^1].HasSqliteWriteWaitAvgMs); // test sunucusu SQLite deposunda; sayaçlar düğümünkü
        Assert.DoesNotContain(analysis.Findings, f => f.Severity == FindingSeverity.Critical);
    }

    /// <summary>Elle ilerletilen zaman damgası (yalnızca süre ölçümü için).</summary>
    private sealed class ManualTime : TimeProvider
    {
        public long Now { get; set; } = 1;

        public override long GetTimestamp() => Now;
    }
}
