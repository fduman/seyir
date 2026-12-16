using Seyir.Testing;
using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
using Seyir.Core;
using Seyir.Core.Cells;
using Seyir.Core.Flows;
using Seyir.Core.Lanes;
using Seyir.Core.Ports;
using Seyir.Core.Queues;
using Seyir.Persistence;
using Seyir.Persistence.Sqlite;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Command.V1;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;

namespace Seyir.Engine.Tests;

/// <summary>
/// Eşleşme uçtan uca: motor -> dispatch kuyruğu -> lane (senkron eşleşme ya da kalıcı backlog) -> poll ->
/// motorda başlatma. Gerçek SQLite store'larıyla.
/// </summary>
public sealed class LaneTests : IAsyncLifetime
{
    private static readonly CellId Cell = new(1);
    private static readonly RealmId Realm = new(Guid.Parse("0f1e2d3c-4b5a-4968-8776-655443322110"));
    private static readonly TimeSpan ShortPoll = TimeSpan.FromMilliseconds(200);
    private static readonly TimeSpan LongPoll = TimeSpan.FromSeconds(10);

    private SqliteDatabase _db = null!;
    private SqliteLaneStore _laneStore = null!;
    private SqliteCellQueueStore _queue = null!;
    private CellContext _cell = null!;
    private FlowEngine _engine = null!;
    private LaneRegistry _lanes = null!;
    private CancellationTokenSource _stop = null!;
    private Task _dispatchLoop = null!;

    public async ValueTask InitializeAsync()
    {
        _db = new SqliteDatabase($"Data Source=lanes-{Guid.NewGuid():N};Mode=Memory;Cache=Shared");
        await using (var conn = await _db.OpenAsync(Ct))
        await using (var session = new SqliteSchemaSession(conn))
        {
            var runner = new MigrationRunner(SqliteSchema.Steps, TimeProvider.System);
            await runner.MigrateAsync(session, runner.LatestVersion, contractGateOpen: true, Ct);
        }
        _laneStore = new SqliteLaneStore(_db);
        _queue = new SqliteCellQueueStore(_db);
        _cell = (await CellContext.AcquireAsync(Cell, new SqliteCellLeaseStore(_db), () => FlowCodec.Encode(new CellState()), null, Ct))!;
        _engine = new FlowEngine(_cell, new SqliteFlowStore(_db), new SqliteJournalStore(_db));
        _lanes = NewRegistry();

        var dispatch = new DispatchProcessor(_cell, _queue, new LaneDispatchSink(_lanes),
            new QueueProcessorOptions { IdleDelay = TimeSpan.FromMilliseconds(20), ErrorDelay = TimeSpan.FromMilliseconds(20) });
        _engine.AfterWrite = dispatch.Notify;
        _stop = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        _dispatchLoop = dispatch.RunAsync(_stop.Token);
    }

    public async ValueTask DisposeAsync()
    {
        await _stop.CancelAsync();
        await _dispatchLoop;
        _stop.Dispose();
        _lanes.Dispose();
        await _cell.DisposeAsync();
        await _db.DisposeAsync();
    }

    private LaneRegistry NewRegistry() => new(_laneStore, new FlowTaskStarter(_ => _engine));

    private static LaneKey Turns(string queue = "orders") => new(Realm, queue, LaneKind.Turn);

    private static FlowStartRequest Request(string flowId = "order-1") =>
        new(Realm, flowId, $"req-{flowId}", "OrderFlow", "orders", Input: null, RunTimeout: null, TurnTimeout: TimeSpan.FromSeconds(10), Identity: "client");

    private static PollRequest Poll(string id = "poll-1") => new("worker-1", id);

    private static async Task WaitForAsync(Func<Task<bool>> condition)
    {
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (!await condition() && DateTime.UtcNow < deadline)
        {
            await Task.Delay(20, Ct);
        }
        Assert.True(await condition(), "condition not reached in time");
    }

    private async Task<int> BacklogInStoreAsync(LaneKey lane) => (await _laneStore.ReadAllAsync(lane, 100, Ct)).Count;

    private async Task<int> DispatchQueueLengthAsync() =>
        (await _queue.ReadAsync(Cell, CellQueueKind.Dispatch, QueueKey.Min, QueueKey.Max, 100, Ct)).Tasks.Count;

    [Fact]
    public async Task A_backlog_task_of_an_unknown_kind_is_held_without_failing_polls_or_being_deleted()
    {
        // Daha yeni bir düğümün yazdığı iş türü: başlatılamaz. Eskiden "bayat" sayılıp silinirdi; sonra her poll'u
        // "ulaşılamıyor" sayacına sokup Unavailable ile düşürürdü. Şimdi bekletilir, arkasındaki iş verilir, store'da kalır.
        var known = new DispatchRecord { RealmId = Realm.ToString(), FlowId = "newer-1", RunId = Guid.NewGuid().ToString(), TaskQueue = "orders" };
        var unknown = DispatchRecord.Parser.ParseFrom(known.ToByteArray().Concat(new byte[] { 0x62, 0x02, 0x08, 0x05 }).ToArray());
        Assert.Equal(DispatchRecord.WorkOneofCase.None, unknown.WorkCase);
        await _lanes.Get(Turns()).OfferAsync(unknown, Ct);
        await _engine.StartAsync(Request(), Ct); // arkasında bilinen bir turn

        var started = Assert.IsType<StartedTurn>(await _lanes.Get(Turns()).PollAsync(Poll(), LongPoll, Ct));
        Assert.Equal("order-1", started.Flow.FlowId);
        Assert.Null(await _lanes.Get(Turns()).PollAsync(Poll("poll-2"), TimeSpan.FromMilliseconds(200), Ct)); // hata değil, boş
        await WaitForAsync(async () => await BacklogInStoreAsync(Turns()) == 1); // tanınmayan iş store'da kaldı
    }

    [Fact]
    public async Task Waiting_poller_receives_the_first_turn_without_touching_the_backlog()
    {
        var poll = _lanes.Get(Turns()).PollAsync(Poll(), LongPoll, Ct).AsTask();
        await WaitForAsync(() => Task.FromResult(_lanes.Get(Turns()).WaitingPollers == 1));

        var run = await _engine.StartAsync(Request(), Ct);
        var started = Assert.IsType<StartedTurn>(await poll);

        Assert.Equal(run.RunId, started.Flow.RunId);
        Assert.Equal(2, started.ScheduledEventId);
        Assert.Equal(3, started.StartedEventId);
        Assert.Equal(
            new[] { EventType.WorkflowExecutionStarted, EventType.WorkflowTaskScheduled, EventType.WorkflowTaskStarted },
            started.History.Select(e => e.EventType));
        Assert.Equal(0, await BacklogInStoreAsync(Turns()));
    }

    [Fact]
    public async Task Without_a_poller_the_turn_waits_durably_in_the_backlog()
    {
        await _engine.StartAsync(Request(), Ct);
        await WaitForAsync(async () => await BacklogInStoreAsync(Turns()) == 1 && await DispatchQueueLengthAsync() == 0);

        var started = Assert.IsType<StartedTurn>(await _lanes.Get(Turns()).PollAsync(Poll(), LongPoll, Ct));
        Assert.Equal(2, started.ScheduledEventId);
        await WaitForAsync(async () => await BacklogInStoreAsync(Turns()) == 0); // arka planda silinir
    }

    [Fact]
    public async Task A_cold_registry_finds_the_backlog_left_by_the_previous_one()
    {
        await _engine.StartAsync(Request(), Ct);
        await WaitForAsync(async () => await BacklogInStoreAsync(Turns()) == 1);

        using var cold = NewRegistry(); // yeniden başlatılmış düğüm gibi: bellekte hiçbir şey yok
        var started = await cold.Get(Turns()).PollAsync(Poll(), LongPoll, Ct);
        Assert.IsType<StartedTurn>(started);
    }

    [Fact]
    public async Task Duplicate_dispatch_of_a_started_turn_is_dropped()
    {
        var run = await _engine.StartAsync(Request(), Ct);
        await WaitForAsync(async () => await BacklogInStoreAsync(Turns()) == 1);
        var lane = _lanes.Get(Turns());
        Assert.IsType<StartedTurn>(await lane.PollAsync(Poll("p1"), LongPoll, Ct));

        // En az bir kez teslim: aynı dispatch kaydı ikinci kez gelir (ör. silinmeden önce çöken işleyici).
        var duplicate = new DispatchRecord
        {
            RealmId = Realm.ToString(), FlowId = "order-1", RunId = run.RunId.ToString(), TaskQueue = "orders",
            Turn = new TurnDispatch { ScheduledEventId = 2, Attempt = 1 },
        };
        await lane.OfferAsync(duplicate, Ct);
        Assert.Null(await lane.PollAsync(Poll("p2"), ShortPoll, Ct)); // bayat: atıldı, poll süresi doldu
        await WaitForAsync(async () => await BacklogInStoreAsync(Turns()) == 0);
    }

    [Fact]
    public async Task Refreshed_lane_sees_work_that_another_owner_wrote_while_it_was_idle()
    {
        // Halkalar yakınsarken başka bir düğüm lane'e yazdı; bu lane'in belleği "store'da başka iş yok" diyor.
        using var owner = NewRegistry();
        Assert.Null(await owner.Get(Turns()).PollAsync(Poll("idle"), ShortPoll, Ct));
        var waiting = owner.Get(Turns()).PollAsync(Poll("p1"), LongPoll, Ct).AsTask();
        await WaitForAsync(() => Task.FromResult(owner.Get(Turns()).WaitingPollers == 1));

        await _engine.StartAsync(Request(), Ct); // dispatch diğer registry'deki lane'e yazar
        await WaitForAsync(async () => await BacklogInStoreAsync(Turns()) == 1);
        await Task.Delay(ShortPoll, Ct);
        Assert.False(waiting.IsCompleted);

        owner.Get(Turns()).Refresh(); // üyelik değişti: sahiplik yeniden doğrulanır, store yeniden okunur
        Assert.IsType<StartedTurn>(await waiting);
        await WaitForAsync(async () => await BacklogInStoreAsync(Turns()) == 0);
    }

    [Fact]
    public async Task Periodic_recheck_delivers_work_written_by_a_node_with_a_stale_ring()
    {
        // Fable 2d: bu lane üyeliği çoktan yenilemiş ve boşta; başka düğüm (eski halkayla) sonradan yazdı. Epoch'a
        // dokunmayan düzenli yoklama işi görür; o düğüm epoch'u aldığı için ilk silme reddedilir, lane kendini sıfırlar.
        using var owner = NewRegistry();
        Assert.Null(await owner.Get(Turns()).PollAsync(Poll("idle"), ShortPoll, Ct));
        var waiting = owner.Get(Turns()).PollAsync(Poll("p1"), LongPoll, Ct).AsTask();
        await WaitForAsync(() => Task.FromResult(owner.Get(Turns()).WaitingPollers == 1));

        await _engine.StartAsync(Request(), Ct);
        await WaitForAsync(async () => await BacklogInStoreAsync(Turns()) == 1);

        owner.Get(Turns()).Recheck();
        Assert.IsType<StartedTurn>(await waiting);
    }

    [Fact]
    public async Task Removed_lane_releases_its_pollers_and_comes_back_cold()
    {
        var lane = _lanes.Get(Turns("moving"));
        var waiting = lane.PollAsync(Poll(), LongPoll, Ct).AsTask();
        await WaitForAsync(() => Task.FromResult(lane.WaitingPollers == 1));

        _lanes.Remove(Turns("moving")); // lane başka düğüme geçti
        Assert.Null(await waiting);
        Assert.NotSame(lane, _lanes.Get(Turns("moving")));
    }

    [Fact]
    public void Task_queue_partitions_keep_the_first_partition_under_the_queue_name()
    {
        Assert.Equal(Turns(), LanePartitions.KeyOf(Realm, "orders", LaneKind.Turn, LanePartitions.Pick()));
        Assert.Equal(0, LanePartitions.PartitionOf(Turns()));
        Assert.True(LanePartitions.IsValidPartition(0));
        Assert.False(LanePartitions.IsValidPartition(LanePartitions.Count));
        Assert.True(LanePartitions.IsValidName("orders"));
        Assert.False(LanePartitions.IsValidName("/_sys/orders/1"));
        Assert.False(LanePartitions.IsValidName(""));
    }

    [Fact]
    public async Task Poll_with_nothing_to_do_times_out_empty()
    {
        var lane = _lanes.Get(Turns("idle"));
        Assert.Null(await lane.PollAsync(Poll(), ShortPoll, Ct));
        Assert.Equal(0, lane.WaitingPollers);
    }

    [Fact]
    public async Task Canceled_poll_leaves_no_waiter_behind()
    {
        var lane = _lanes.Get(Turns("idle"));
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        var poll = lane.PollAsync(Poll(), LongPoll, cancel.Token).AsTask();
        await WaitForAsync(() => Task.FromResult(lane.WaitingPollers == 1));
        await cancel.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => poll);
        Assert.Equal(0, lane.WaitingPollers);
    }

    [Fact]
    public async Task Scheduled_activity_reaches_the_activity_lane()
    {
        var run = await _engine.StartAsync(Request(), Ct);
        var flow = new FlowRef(Realm, "order-1", run.RunId);
        var turn = Assert.IsType<StartedTurn>(await _lanes.Get(Turns()).PollAsync(Poll(), LongPoll, Ct));

        var schedule = new Command
        {
            CommandType = CommandType.ScheduleActivityTask,
            ScheduleActivityTaskCommandAttributes = new ScheduleActivityTaskCommandAttributes
            {
                ActivityId = "charge",
                ActivityType = new ActivityType { Name = "Charge" },
                StartToCloseTimeout = Duration.FromTimeSpan(TimeSpan.FromMinutes(1)),
                Input = new Payloads(),
            },
        };
        var completed = await _engine.UpdateAsync(flow, (m, now) => m.CompleteTurn(turn.StartedEventId, new TurnCompletion([schedule], "worker-1"), now), Ct);
        Assert.Equal(FlowCallStatus.Ok, completed.Status);

        var step = Assert.IsType<StartedStep>(await _lanes.Get(new LaneKey(Realm, "orders", LaneKind.Step)).PollAsync(Poll("a1"), LongPoll, Ct));
        Assert.Equal("charge", step.Step.ActivityId);
        Assert.Equal("Charge", step.Step.Scheduled.ActivityType.Name);
        Assert.NotNull(await _engine.ReadAsync(flow, m => m.Steps[step.Step.ScheduledEventId].StartedTime, Ct));
    }

    // ------------------------------------------------------------------ query

    private static Protocol.Node.QueryTask QueryTask(string id = "q-1") => new()
    {
        QueryId = id,
        FlowId = "order-1",
        RunId = Guid.NewGuid().ToString(),
        Query = new Temporalio.Api.Query.V1.WorkflowQuery { QueryType = "state" },
    };

    private static Temporalio.Api.Query.V1.WorkflowQueryResult Answered(string text) => new()
    {
        ResultType = QueryResultType.Answered,
        Answer = new Payloads { Payloads_ = { new Payload { Data = ByteString.CopyFromUtf8(text) } } },
    };

    [Fact]
    public async Task Query_goes_to_a_waiting_poller_and_returns_its_answer()
    {
        var lane = _lanes.Get(Turns("queries"));
        var poll = lane.PollAsync(Poll(), LongPoll, Ct).AsTask();
        await WaitForAsync(() => Task.FromResult(lane.WaitingPollers == 1));

        var flow = new FlowRef(Realm, "order-1", Guid.NewGuid());
        var query = lane.QueryAsync(flow, QueryTask(), deadline: null, Ct).AsTask();
        var given = Assert.IsType<StartedQuery>(await poll);
        Assert.Equal("q-1", given.Task.QueryId);
        Assert.Equal(Turns("queries"), given.Lane);
        Assert.False(query.IsCompleted);

        Assert.True(lane.AnswerQuery("q-1", Answered("hazır")));
        Assert.Equal("hazır", (await query).Answer.Payloads_[0].Data.ToStringUtf8());
        Assert.False(lane.AnswerQuery("q-1", Answered("tekrar"))); // cevaplanmış query'ye ikinci cevap yok
        Assert.Equal(0, lane.PendingOffers);
    }

    [Fact]
    public async Task Query_waits_for_the_next_poller_before_the_backlog()
    {
        await _engine.StartAsync(Request(), Ct);
        await WaitForAsync(async () => await BacklogInStoreAsync(Turns()) == 1);
        var lane = _lanes.Get(Turns());

        var query = lane.QueryAsync(new FlowRef(Realm, "order-1", Guid.NewGuid()), QueryTask(), deadline: null, Ct).AsTask();
        Assert.False(lane.AnswerQuery("q-1", Answered("erken"))); // henüz bir poller'a verilmedi
        Assert.IsType<StartedQuery>(await lane.PollAsync(Poll("p1"), LongPoll, Ct)); // backlog'daki turn'den önce
        Assert.IsType<StartedTurn>(await lane.PollAsync(Poll("p2"), LongPoll, Ct));
        Assert.True(lane.AnswerQuery("q-1", Answered("tamam")));
        await query;
    }

    [Fact]
    public async Task Unanswered_query_ends_with_its_caller_and_a_closed_lane_fails_it()
    {
        var lane = _lanes.Get(Turns("queries"));
        using (var cancel = CancellationTokenSource.CreateLinkedTokenSource(Ct))
        {
            var waiting = lane.QueryAsync(new FlowRef(Realm, "order-1", Guid.NewGuid()), QueryTask(), deadline: null, cancel.Token).AsTask();
            await cancel.CancelAsync();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => waiting);
        }
        Assert.Equal(0, lane.PendingOffers);
        Assert.Null(await lane.PollAsync(Poll(), ShortPoll, Ct)); // süresi dolan query poller'a verilmez

        var pending = lane.QueryAsync(new FlowRef(Realm, "order-1", Guid.NewGuid()), QueryTask("q-2"), deadline: null, Ct).AsTask();
        _lanes.Remove(Turns("queries")); // lane başka düğüme geçti
        await Assert.ThrowsAsync<LaneUnavailableException>(() => pending);
    }

    [Fact]
    public async Task Turn_carries_the_queries_waiting_for_it()
    {
        var run = await _engine.StartAsync(Request(), Ct);
        var flow = new FlowRef(Realm, "order-1", run.RunId);
        var plan = await _engine.PlanQueryAsync(flow, new Temporalio.Api.Query.V1.WorkflowQuery { QueryType = "state" },
            QueryRejectCondition.None, deadline: null, direct: false, Ct);
        Assert.Equal(QueryPlanKind.Buffered, plan.Kind);

        var turn = Assert.IsType<StartedTurn>(await _lanes.Get(Turns()).PollAsync(Poll(), LongPoll, Ct));
        Assert.Equal("state", Assert.Single(turn.Queries!).Value.QueryType);
        _engine.RemoveQuery(plan.Buffered!);
    }

    [Fact]
    public async Task Query_without_a_recent_poller_fails_just_before_its_deadline()
    {
        var lane = _lanes.Get(Turns("nobody"));
        var flow = new FlowRef(Realm, "order-1", Guid.NewGuid());
        await Assert.ThrowsAsync<NoRecentPollerException>(() =>
            lane.QueryAsync(flow, QueryTask(), DateTime.UtcNow.AddSeconds(1.5), Ct).AsTask()); // hiç poll görülmedi
        Assert.Equal(0, lane.PendingOffers);

        // Yakın zamanda poll gören lane'de query süresinin sonuna kadar bekler.
        Assert.Null(await lane.PollAsync(Poll(), TimeSpan.FromMilliseconds(50), Ct));
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        cancel.CancelAfter(TimeSpan.FromSeconds(2));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            lane.QueryAsync(flow, QueryTask("q-2"), DateTime.UtcNow.AddSeconds(1.5), cancel.Token).AsTask());
    }

    [Fact]
    public async Task Pending_queries_are_limited_per_lane()
    {
        using var registry = new LaneRegistry(_laneStore, new FlowTaskStarter(_ => _engine), new LaneOptions { MaxPendingQueries = 1 });
        var lane = registry.Get(Turns("limited"));
        var flow = new FlowRef(Realm, "order-1", Guid.NewGuid());
        var first = lane.QueryAsync(flow, QueryTask(), deadline: null, Ct).AsTask();
        await Assert.ThrowsAsync<QueryLimitExceededException>(() => lane.QueryAsync(flow, QueryTask("q-2"), deadline: null, Ct).AsTask());

        var given = Assert.IsType<StartedQuery>(await lane.PollAsync(Poll(), LongPoll, Ct));
        lane.FailQuery(given.Task.QueryId, "history okunamadı");
        await Assert.ThrowsAsync<QueryTaskFailedException>(() => first);
    }

    [Fact]
    public async Task Query_given_to_a_poller_that_left_goes_to_the_next_one()
    {
        var lane = _lanes.Get(Turns("queries"));
        var query = lane.QueryAsync(new FlowRef(Realm, "order-1", Guid.NewGuid()), QueryTask(), deadline: null, Ct).AsTask();
        Assert.Null(await lane.PollAsync(new PollRequest("worker-1", "gone", DateTime.UtcNow.AddSeconds(-1)), ShortPoll, Ct)); // süresi dolmuş poll'a verilmez

        var first = Assert.IsType<StartedQuery>(await lane.PollAsync(Poll("p1"), LongPoll, Ct));
        lane.ReturnQuery(first); // poller gitti
        var second = Assert.IsType<StartedQuery>(await lane.PollAsync(Poll("p2"), LongPoll, Ct));
        Assert.Equal(first.Task.QueryId, second.Task.QueryId);
        Assert.True(lane.AnswerQuery(second.Task.QueryId, Answered("ikinci")));
        Assert.Equal("ikinci", (await query).Answer.Payloads_[0].Data.ToStringUtf8());
    }

    // ------------------------------------------------------------------ Nexus

    private static LaneKey NexusLane(string queue = "nexus") => new(Realm, queue, LaneKind.Nexus);

    private static Protocol.Node.NexusTask NexusTask(string id = "n-1") => new() { TaskId = id, Request = new() { Endpoint = "orders" } };

    private static NexusOfferResult NexusAnswer() => new(new Temporalio.Api.Nexus.V1.Response { CancelOperation = new() }, null, null);

    [Fact]
    public async Task Nexus_task_goes_to_a_poller_and_returns_its_answer()
    {
        var lane = _lanes.Get(NexusLane());
        var offer = lane.OfferNexusAsync(NexusTask(), LongPoll, Ct).AsTask();
        Assert.False(lane.AnswerNexus("n-1", NexusAnswer())); // henüz bir worker'a verilmedi
        var given = Assert.IsType<StartedNexus>(await lane.PollAsync(Poll(), LongPoll, Ct));
        lane.ReturnNexus(given); // poller gitti: sonraki alır
        Assert.Same(given, await lane.PollAsync(Poll("p2"), LongPoll, Ct));

        Assert.False(lane.AnswerQuery("n-1", Answered("yanlış tür"))); // görevi harcamaz
        var answer = NexusAnswer();
        Assert.True(lane.AnswerNexus("n-1", answer));
        Assert.Same(answer, await offer);
        Assert.False(lane.AnswerNexus("n-1", answer)); // ikinci cevap yok
        Assert.Equal(0, lane.PendingOffers);
    }

    [Fact]
    public async Task Nexus_offer_times_out_and_says_whether_a_worker_took_it()
    {
        var lane = _lanes.Get(NexusLane());
        Assert.Equal(new NexusOfferResult(null, null, null, TimedOut: true, Delivered: false), await lane.OfferNexusAsync(NexusTask(), ShortPoll, Ct));
        Assert.Null(await lane.PollAsync(Poll(), ShortPoll, Ct)); // süresi dolan görev verilmez

        var poll = lane.PollAsync(Poll(), LongPoll, Ct).AsTask();
        var offer = await lane.OfferNexusAsync(NexusTask("n-2"), ShortPoll, Ct);
        Assert.IsType<StartedNexus>(await poll);
        Assert.Equal((true, true), (offer.TimedOut, offer.Delivered));
        Assert.False(lane.AnswerNexus("n-2", NexusAnswer())); // geç kalan cevap
        Assert.Equal(0, lane.PendingOffers);
    }

    [Fact]
    public async Task Nexus_lane_lives_in_memory_is_limited_and_fails_its_callers_when_closed()
    {
        var lanes = new LaneRegistry(_laneStore, new FlowTaskStarter(_ => _engine), new LaneOptions { MaxPendingQueries = 1 });
        using var _ = lanes;
        var offer = lanes.Get(NexusLane()).OfferNexusAsync(NexusTask(), LongPoll, Ct).AsTask();
        await Assert.ThrowsAsync<LaneBusyException>(() => lanes.Get(NexusLane()).OfferNexusAsync(NexusTask("n-2"), LongPoll, Ct).AsTask());
        Assert.Equal(0, (await lanes.DescribeAsync(NexusLane(), Ct)).BacklogCount);
        lanes.Remove(NexusLane());
        await Assert.ThrowsAsync<LaneUnavailableException>(() => offer);
    }

    // ------------------------------------------------------------------ sticky

    private static LaneKey Sticky(string queue = "worker-1:sticky") => new(Realm, queue, LaneKind.StickyTurn);

    /// <summary>İlk turn'ü normal kuyruktan alıp sticky öznitelikleriyle tamamlar; sonra signal yeni turn açar.</summary>
    private async Task<FlowRef> CompleteFirstTurnStickyAsync(string stickyQueue = "worker-1:sticky")
    {
        var run = await _engine.StartAsync(Request(), Ct);
        var flow = new FlowRef(Realm, "order-1", run.RunId);
        var first = Assert.IsType<StartedTurn>(await _lanes.Get(Turns()).PollAsync(Poll("p1"), LongPoll, Ct));
        var completed = await _engine.UpdateAsync(flow, (m, now) => m.CompleteTurn(first.StartedEventId,
            new TurnCompletion([], "worker-1") { StickyQueue = stickyQueue, StickyScheduleToStart = TimeSpan.FromSeconds(30) }, now), Ct);
        Assert.Equal(FlowCallStatus.Ok, completed.Status);
        return flow;
    }

    private Task<FlowCallResult> SignalAsync(FlowRef flow) =>
        _engine.UpdateAsync(flow, (m, now) => m.Signal("dürt", null, null, "client", "sig-1", now), Ct).AsTask();

    [Fact]
    public async Task Sticky_poller_gets_the_next_turn_with_only_the_new_events()
    {
        var flow = await CompleteFirstTurnStickyAsync();
        var sticky = _lanes.Get(Sticky());
        var poll = sticky.PollAsync(Poll("p2"), LongPoll, Ct).AsTask();
        await WaitForAsync(() => Task.FromResult(sticky.WaitingPollers == 1));

        await SignalAsync(flow);
        var started = Assert.IsType<StartedTurn>(await poll);
        Assert.Equal(3, started.PreviousStartedEventId);
        Assert.Equal(4, started.History[0].EventId); // önceki turn'ün Completed olayından başlar
        Assert.Equal(EventType.WorkflowTaskStarted, started.History[^1].EventType);
        Assert.Equal("orders", started.TaskQueue);
        Assert.True(await _engine.ReadAsync(flow, m => m.IsSticky, Ct));
    }

    [Fact]
    public async Task Sticky_turn_without_a_recent_sticky_poller_goes_to_the_normal_queue_and_clears_sticky()
    {
        var flow = await CompleteFirstTurnStickyAsync();
        await SignalAsync(flow); // sticky kuyrukta hiç poll yok: iş normal kuyruğa düşer
        await WaitForAsync(async () => await BacklogInStoreAsync(Turns()) == 1);

        var started = Assert.IsType<StartedTurn>(await _lanes.Get(Turns()).PollAsync(Poll("p2"), LongPoll, Ct));
        Assert.Equal(1, started.History[0].EventId); // başka worker: bütün history
        Assert.False(await _engine.ReadAsync(flow, m => m.IsSticky, Ct));
    }

    [Fact]
    public async Task Removed_sticky_lane_hands_its_backlog_to_the_normal_queue()
    {
        _lanes.StickyHandOff = new LaneDispatchSink(_lanes).DispatchAsync;
        var flow = await CompleteFirstTurnStickyAsync();
        // Worker yakın zamanda poll etti ama şu an beklemiyor: iş bellekteki sticky backlog'a yazılır.
        Assert.Null(await _lanes.Get(Sticky()).PollAsync(Poll("idle"), ShortPoll, Ct));
        await SignalAsync(flow);
        await WaitForAsync(async () => await DispatchQueueLengthAsync() == 0);
        Assert.Equal(0, await BacklogInStoreAsync(Turns())); // sticky backlog bellekte, normal kuyrukta değil

        _lanes.Remove(Sticky()); // sahiplik başka düğüme geçti ya da worker kapandı
        await WaitForAsync(async () => await BacklogInStoreAsync(Turns()) == 1);
        Assert.IsType<StartedTurn>(await _lanes.Get(Turns()).PollAsync(Poll("p2"), LongPoll, Ct));
        Assert.False(await _engine.ReadAsync(flow, m => m.IsSticky, Ct));
    }

    [Fact]
    public async Task Idle_sticky_lanes_are_evicted_but_recent_ones_stay()
    {
        var time = new Microsoft.Extensions.Time.Testing.FakeTimeProvider(DateTimeOffset.UtcNow);
        using var lanes = new LaneRegistry(_laneStore, new FlowTaskStarter(_ => _engine), new LaneOptions { Time = time });
        var idle = lanes.Get(Sticky("idle"));
        Assert.False(lanes.IsStickyAvailable(Sticky("idle"))); // hiç poll yok
        Assert.Null(await lanes.Get(Sticky("busy")).PollAsync(Poll(), TimeSpan.Zero, Ct));
        Assert.True(lanes.IsStickyAvailable(Sticky("busy")));

        time.Advance(LaneRegistry.StickyPollerWindow + TimeSpan.FromSeconds(1));
        Assert.False(lanes.IsStickyAvailable(Sticky("busy")));
        lanes.EvictIdleInMemory();
        Assert.NotNull(lanes.TryGet(Sticky("idle"))); // henüz uzun süre geçmedi

        time.Advance(LaneRegistry.StickyIdleTimeout);
        lanes.EvictIdleInMemory();
        Assert.Null(lanes.TryGet(Sticky("idle")));
        Assert.Null(lanes.TryGet(Sticky("busy")));
        Assert.NotSame(idle, lanes.Get(Sticky("idle")));
    }

    [Fact]
    public async Task Sticky_lane_counts_a_poll_as_recent_when_the_poll_ends()
    {
        var time = new Microsoft.Extensions.Time.Testing.FakeTimeProvider(DateTimeOffset.UtcNow);
        using var lanes = new LaneRegistry(_laneStore, new FlowTaskStarter(_ => _engine), new LaneOptions { Time = time });
        var poll = lanes.Get(Sticky()).PollAsync(Poll(), TimeSpan.FromSeconds(55), Ct).AsTask();
        await WaitForAsync(() => Task.FromResult(lanes.Get(Sticky()).WaitingPollers == 1));
        time.Advance(TimeSpan.FromSeconds(55)); // uzun poll boş döner; worker henüz yeniden poll etmedi
        Assert.Null(await poll);
        Assert.True(lanes.IsStickyAvailable(Sticky())); // Temporal: poll bitişi de "son poll"
        time.Advance(LaneRegistry.StickyPollerWindow + TimeSpan.FromSeconds(1));
        Assert.False(lanes.IsStickyAvailable(Sticky()));
    }

    [Fact]
    public async Task Sticky_store_never_reuses_an_epoch_after_a_lane_is_forgotten()
    {
        var store = new StickyLaneStore();
        var key = Sticky();
        var first = await store.AcquireAsync(key, Ct);
        Assert.True(await store.AppendAsync(key, first, [new LaneTask((first.Value << 32) | 0, FlowCodec.Encode(new DispatchRecord()), LaneSubqueues.Default, 0)], Ct));
        Assert.Single(store.Forget(key));

        var second = await store.AcquireAsync(key, Ct);
        Assert.True(second.Value > first.Value);
        var task = new LaneTask((second.Value << 32) | 0, FlowCodec.Encode(new DispatchRecord()), LaneSubqueues.Default, 0);
        Assert.True(await store.AppendAsync(key, second, [task], Ct));
        // Kaldırılmış eski lane örneğinin geç kalan yazısı ve silmesi yenisine dokunmaz.
        Assert.False(await store.CompleteAsync(key, first, [task.Id], Ct));
        Assert.False(await store.AppendAsync(key, first, [task], Ct));
        Assert.Single(await store.ReadAllAsync(key, 10, Ct));
    }
}
