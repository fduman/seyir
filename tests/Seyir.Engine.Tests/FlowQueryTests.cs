using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
using Microsoft.Extensions.Time.Testing;
using Seyir.Core;
using Seyir.Core.Cells;
using Seyir.Core.Flows;
using Seyir.Persistence;
using Seyir.Persistence.Sqlite;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Command.V1;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.Query.V1;

namespace Seyir.Engine.Tests;

/// <summary>
/// Query kararı ve turn'ü bekleyen (tutarlı) query'ler (Temporal: history QueryWorkflow ve query registry), gerçek
/// SQLite store'larıyla.
/// </summary>
public sealed class FlowQueryTests : IAsyncLifetime
{
    private static readonly CellId Cell = new(1);
    private static readonly RealmId Realm = new(Guid.Parse("6a7b8c9d-0e1f-4a2b-8c3d-4e5f6a7b8c9d"));
    private static readonly WorkflowQuery State = new() { QueryType = "state" };

    private readonly FakeTimeProvider _time = new(new DateTimeOffset(2026, 11, 28, 9, 0, 0, TimeSpan.Zero));
    private SqliteDatabase _db = null!;
    private CellContext _cell = null!;
    private FlowEngine _engine = null!;

    public async ValueTask InitializeAsync()
    {
        _db = new SqliteDatabase($"Data Source=queries-{Guid.NewGuid():N};Mode=Memory;Cache=Shared");
        await using (var conn = await _db.OpenAsync(Ct))
        await using (var session = new SqliteSchemaSession(conn))
        {
            var runner = new MigrationRunner(SqliteSchema.Steps, TimeProvider.System);
            await runner.MigrateAsync(session, runner.LatestVersion, contractGateOpen: true, Ct);
        }
        _cell = (await CellContext.AcquireAsync(Cell, new SqliteCellLeaseStore(_db), () => FlowCodec.Encode(new CellState()), null, Ct))!;
        _engine = new FlowEngine(_cell, new SqliteFlowStore(_db), new SqliteJournalStore(_db), new FlowEngineOptions
        {
            Time = _time,
            MachineLimits = FlowMachineLimits.Default with { MaxPayloadBytes = 1024 },
        });
    }

    public async ValueTask DisposeAsync()
    {
        await _cell.DisposeAsync();
        await _db.DisposeAsync();
    }

    private async Task<FlowRef> StartAsync(TimeSpan? delay = null)
    {
        var request = new FlowStartRequest(Realm, "order-1", "req-1", "OrderFlow", "orders", Input: null, RunTimeout: null,
            TurnTimeout: TimeSpan.FromSeconds(10), Identity: "client") { FirstTurnDelay = delay };
        var started = await _engine.StartAsync(request, Ct);
        Assert.Equal(FlowCallStatus.Ok, started.Status);
        return new FlowRef(Realm, "order-1", started.RunId);
    }

    private async Task<long> StartTurnAsync(FlowRef flow, string requestId = "poll-1")
    {
        long scheduled = await _engine.ReadAsync(flow, m => m.Info.Turn.ScheduledEventId, Ct);
        Assert.Equal(FlowCallStatus.Ok, (await _engine.UpdateAsync(flow, (m, now) => m.RecordTurnStarted(scheduled, requestId, "worker", now), Ct)).Status);
        return await _engine.ReadAsync(flow, m => m.Info.Turn.StartedEventId, Ct);
    }

    private static TurnCompletion Timer() => new([new Command
    {
        CommandType = CommandType.StartTimer,
        StartTimerCommandAttributes = new StartTimerCommandAttributes { TimerId = "t1", StartToFireTimeout = Duration.FromTimeSpan(TimeSpan.FromHours(1)) },
    }], "worker");

    private static TurnCompletion Complete() => new(
        [new Command { CommandType = CommandType.CompleteWorkflowExecution, CompleteWorkflowExecutionCommandAttributes = new() }], "worker");

    private static WorkflowQueryResult Answer(string text) => new()
    {
        ResultType = QueryResultType.Answered,
        Answer = new Payloads { Payloads_ = { new Payload { Data = ByteString.CopyFromUtf8(text) } } },
    };

    private ValueTask<QueryPlan> PlanAsync(FlowRef flow, QueryRejectCondition reject = QueryRejectCondition.None, DateTimeOffset? deadline = null,
        bool direct = false) => _engine.PlanQueryAsync(flow, State, reject, deadline ?? _time.GetUtcNow().AddSeconds(30), direct, Ct);

    /// <summary>Turn'ü tamamlar; bekleyen turn kalmaz (timer bekleniyor).</summary>
    private async Task CompleteTurnAsync(FlowRef flow, long startedEventId, TurnCompletion completion, Dictionary<string, WorkflowQueryResult>? results = null) =>
        Assert.Equal(FlowCallStatus.Ok, (await _engine.CompleteTurnAsync(flow, startedEventId, completion, results, Ct)).Status);

    [Fact]
    public async Task Query_waiting_for_the_first_turn_is_answered_by_its_completion()
    {
        var flow = await StartAsync();
        var plan = await PlanAsync(flow);
        Assert.Equal(QueryPlanKind.Buffered, plan.Kind);
        var query = plan.Buffered!;

        long started = await StartTurnAsync(flow);
        Assert.Equal("state", _engine.BufferedQueries(flow)![query.Id].QueryType);
        Assert.False(query.Outcome.IsCompleted);

        await CompleteTurnAsync(flow, started, Timer(), new() { [query.Id] = Answer("bekliyor") });
        var outcome = await query.Outcome;
        Assert.Equal(BufferedQueryState.Answered, outcome.State);
        Assert.Equal("bekliyor", outcome.Result!.Answer.Payloads_[0].Data.ToStringUtf8());
        Assert.Null(_engine.BufferedQueries(flow));
    }

    [Fact]
    public async Task Query_without_a_pending_turn_goes_directly_to_a_runner()
    {
        var flow = await StartAsync();
        long started = await StartTurnAsync(flow);
        await CompleteTurnAsync(flow, started, Timer());

        var plan = await PlanAsync(flow);
        Assert.Equal(QueryPlanKind.Direct, plan.Kind);
        Assert.Equal((flow, "orders"), (plan.Target!.Flow, plan.Target.TaskQueue));

        // Görev bir poller'a verilirken run'ın bütün history'si okunur.
        var read = (await _engine.ReadQueryHistoryAsync(flow, Ct))!;
        Assert.Equal(("OrderFlow", started), (read.WorkflowType, read.PreviousStartedEventId));
        Assert.Equal(await _engine.ReadAsync(flow, m => m.NextEventId - 1, Ct), read.History.Count);
        Assert.Null(await _engine.ReadQueryHistoryAsync(flow with { RunId = Guid.NewGuid() }, Ct));
    }

    [Fact]
    public async Task Unanswered_query_is_released_when_no_turn_follows()
    {
        var flow = await StartAsync();
        long started = await StartTurnAsync(flow);
        var query = (await PlanAsync(flow)).Buffered!; // turn çalışırken geldi: o turn'e eklenmedi

        await CompleteTurnAsync(flow, started, Timer());
        Assert.Equal(BufferedQueryState.Unblocked, (await query.Outcome).State);
        Assert.Equal(QueryPlanKind.Direct, (await PlanAsync(flow, direct: true)).Kind);
    }

    [Fact]
    public async Task Query_keeps_waiting_while_a_new_turn_follows_and_a_failed_turn_retries()
    {
        var flow = await StartAsync();
        var query = (await PlanAsync(flow)).Buffered!;
        long started = await StartTurnAsync(flow);
        Assert.Equal(FlowCallStatus.Ok, (await _engine.UpdateAsync(flow, (m, now) =>
            m.FailTurnByRunner(started, WorkflowTaskFailedCause.WorkflowWorkerUnhandledFailure, null, "worker", now), Ct)).Status);
        Assert.False(query.Outcome.IsCompleted); // yeniden denenen turn'le yeniden gönderilir

        long retried = await StartTurnAsync(flow, "poll-2");
        Assert.True(_engine.BufferedQueries(flow)!.ContainsKey(query.Id));
        await CompleteTurnAsync(flow, retried, Timer(), new() { [query.Id] = Answer("ikinci") });
        Assert.Equal("ikinci", (await query.Outcome).Result!.Answer.Payloads_[0].Data.ToStringUtf8());
    }

    [Fact]
    public async Task Only_one_query_waits_per_run_and_oversized_answers_fail()
    {
        var flow = await StartAsync();
        var query = (await PlanAsync(flow)).Buffered!;
        Assert.Equal(QueryPlanKind.BufferFull, (await PlanAsync(flow)).Kind); // Temporal: MaxBufferedQueryCount = 1

        long started = await StartTurnAsync(flow);
        await CompleteTurnAsync(flow, started, Timer(), new() { [query.Id] = Answer(new string('x', 2048)) });
        Assert.Equal(BufferedQueryState.Failed, (await query.Outcome).State);
    }

    [Fact]
    public async Task Rejected_turn_still_answers_the_query()
    {
        var flow = await StartAsync();
        var query = (await PlanAsync(flow)).Buffered!;
        long started = await StartTurnAsync(flow);
        var bad = new TurnCompletion([new Command { CommandType = CommandType.StartTimer, StartTimerCommandAttributes = new() }], "worker");
        Assert.Equal(FlowCallStatus.Rejected, (await _engine.CompleteTurnAsync(flow, started, bad, new Dictionary<string, WorkflowQueryResult> { [query.Id] = Answer("var") }, Ct)).Status);
        Assert.Equal("var", (await query.Outcome).Result!.Answer.Payloads_[0].Data.ToStringUtf8()); // Temporal ile aynı
    }

    [Fact]
    public async Task Repeatedly_failing_turn_makes_queries_not_ready()
    {
        var flow = await StartAsync();
        for (int i = 1; i <= 2; i++)
        {
            long started = await StartTurnAsync(flow, $"poll-{i}");
            Assert.Equal(FlowCallStatus.Ok, (await _engine.UpdateAsync(flow, (m, now) =>
                m.FailTurnByRunner(started, WorkflowTaskFailedCause.WorkflowWorkerUnhandledFailure, null, "worker", now), Ct)).Status);
        }
        var plan = await PlanAsync(flow);
        Assert.Equal((QueryPlanKind.NotReady, "Unable to query workflow due to Workflow Task in failed state."), (plan.Kind, plan.Message));
    }

    [Fact]
    public async Task Closed_run_is_queried_directly_unless_the_reject_condition_refuses()
    {
        var flow = await StartAsync();
        long started = await StartTurnAsync(flow);
        await CompleteTurnAsync(flow, started, Complete());

        Assert.Equal(QueryPlanKind.Direct, (await PlanAsync(flow)).Kind);
        Assert.Equal(QueryPlanKind.Direct, (await PlanAsync(flow, QueryRejectCondition.NotCompletedCleanly)).Kind);
        var rejected = await PlanAsync(flow, QueryRejectCondition.NotOpen);
        Assert.Equal((QueryPlanKind.Rejected, WorkflowExecutionStatus.Completed), (rejected.Kind, rejected.Status));
    }

    [Fact]
    public async Task Run_closed_before_any_turn_completed_is_not_ready_and_releases_its_query()
    {
        var flow = await StartAsync();
        var query = (await PlanAsync(flow)).Buffered!;
        Assert.Equal(FlowCallStatus.Ok, (await _engine.UpdateAsync(flow, (m, now) => m.Terminate("bitti", null, "client", now), Ct)).Status);

        Assert.Equal(BufferedQueryState.Unblocked, (await query.Outcome).State);
        var plan = await PlanAsync(flow, direct: true);
        Assert.Equal(QueryPlanKind.NotReady, plan.Kind);
        Assert.Equal("Workflow execution closed before WorkflowTaskStarted event", plan.Message);
        Assert.Equal(QueryPlanKind.Rejected, (await PlanAsync(flow, QueryRejectCondition.NotCompletedCleanly)).Kind);
    }

    [Fact]
    public async Task Start_delay_longer_than_the_caller_waits_is_not_ready()
    {
        var flow = await StartAsync(TimeSpan.FromHours(1));
        Assert.Equal(QueryPlanKind.NotReady, (await PlanAsync(flow)).Kind);
        var query = (await PlanAsync(flow, deadline: _time.GetUtcNow().AddHours(2))).Buffered!;

        // Gecikme sürerken yazılan olay (signal) query'yi serbest bırakmaz: ilk turn henüz gelmedi.
        Assert.Equal(FlowCallStatus.Ok, (await _engine.UpdateAsync(flow, (m, now) => m.Signal("s", null, null, "client", "sig-1", now), Ct)).Status);
        Assert.False(query.Outcome.IsCompleted);
        _engine.RemoveQuery(query);
    }

    [Fact]
    public async Task Released_engine_clears_waiting_queries()
    {
        var flow = await StartAsync();
        var query = (await PlanAsync(flow)).Buffered!;
        _engine.ReleaseQueries();
        Assert.Equal(BufferedQueryState.Cleared, (await query.Outcome).State);
        Assert.Equal(BufferedQueryState.Cleared, (await (await PlanAsync(flow)).Buffered!.Outcome).State);
    }
}
