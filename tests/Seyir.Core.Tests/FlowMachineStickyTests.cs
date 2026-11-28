using Seyir.Core.Flows;
using Seyir.Core.Queues;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Command.V1;
using Temporalio.Api.Enums.V1;

namespace Seyir.Core.Tests;

/// <summary>Sticky yürütme: sticky kuyruğa zamanlama, ScheduleToStart zaman aşımı, sticky'nin kapanması (Temporal semantiği).</summary>
public sealed class FlowMachineStickyTests
{
    private static readonly DateTimeOffset T0 = new(2026, 11, 28, 9, 0, 0, TimeSpan.Zero);
    private static readonly RealmId Realm = RealmNames.IdOf("default");
    private const string StickyQueue = "host-1:sticky-abc";

    /// <summary>İlk turn sticky öznitelikleriyle tamamlanmış, açık turn'ü olmayan run.</summary>
    private static FlowMachine StickyRun(TimeSpan? scheduleToStart = null)
    {
        var request = new FlowStartRequest(Realm, "order-1", "req-1", "OrderFlow", "orders", null, null, TimeSpan.FromSeconds(10), "client");
        var m = FlowMachine.Start(request, Guid.NewGuid(), Guid.NewGuid(), T0);
        Assert.Equal(FlowOpResult.Ok, m.RecordTurnStarted(m.Info.Turn.ScheduledEventId, "poll-1", "worker", T0));
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(m.Info.Turn.StartedEventId, new TurnCompletion([Timer()], "worker")
        {
            StickyQueue = StickyQueue,
            StickyScheduleToStart = scheduleToStart ?? TimeSpan.FromSeconds(5),
        }, T0));
        m.TakeChanges();
        return m;
    }

    private static Command Timer() => new()
    {
        CommandType = CommandType.StartTimer,
        StartTimerCommandAttributes = new StartTimerCommandAttributes
        {
            TimerId = "t1",
            StartToFireTimeout = Google.Protobuf.WellKnownTypes.Duration.FromTimeSpan(TimeSpan.FromHours(1)),
        },
    };

    /// <summary>Signal yeni bir turn açar; değişiklikler döner.</summary>
    private static FlowChanges Signal(FlowMachine m, string id = "sig-1")
    {
        Assert.Equal(FlowOpResult.Ok, m.Signal("dürt", null, null, "client", id, T0));
        return m.TakeChanges();
    }

    private static DispatchRecord TurnDispatch(FlowChanges c) =>
        (DispatchRecord)c.Tasks.Single(t => t.Kind == CellQueueKind.Dispatch && ((DispatchRecord)t.Record).Turn is not null).Record;

    private static AlarmRecord StickyTimeout(FlowChanges c) =>
        c.Tasks.Select(t => t.Record).OfType<AlarmRecord>().Single(a => a.TurnTimeout is { TimeoutType: (int)TimeoutType.ScheduleToStart });

    [Fact]
    public void Completed_turn_with_sticky_attributes_sends_the_next_turn_to_the_sticky_queue()
    {
        var m = StickyRun();
        Assert.True(m.IsSticky);
        Assert.Equal((StickyQueue, TimeSpan.FromSeconds(5)), (m.StickyTaskQueue, m.StickyScheduleToStart));

        var c = Signal(m);
        var scheduled = c.Events.Single(e => e.EventType == EventType.WorkflowTaskScheduled).WorkflowTaskScheduledEventAttributes;
        Assert.Equal((StickyQueue, TaskQueueKind.Sticky, "orders"), (scheduled.TaskQueue.Name, scheduled.TaskQueue.Kind, scheduled.TaskQueue.NormalName));
        var dispatch = TurnDispatch(c);
        Assert.Equal((StickyQueue, true, "orders"), (dispatch.TaskQueue, dispatch.Sticky, dispatch.NormalTaskQueue));
        Assert.Equal(m.Info.Turn.ScheduledEventId, StickyTimeout(c).TurnTimeout.ScheduledEventId);
        Assert.Contains(c.Tasks, t => t.Kind == CellQueueKind.Alarm && t.FireAt == T0.AddSeconds(5));
    }

    [Fact]
    public void Sticky_poller_starts_the_sticky_turn_and_keeps_sticky()
    {
        var m = StickyRun();
        Signal(m);
        Assert.Equal(FlowOpResult.Ok, m.RecordTurnStarted(m.Info.Turn.ScheduledEventId, "poll-2", "worker", T0, StickyQueue));
        Assert.True(m.IsSticky);
    }

    [Fact]
    public void Turn_falling_back_to_the_normal_queue_clears_sticky_and_a_second_copy_is_stale()
    {
        var m = StickyRun();
        Signal(m);
        long scheduled = m.Info.Turn.ScheduledEventId;
        // Sticky worker poll etmediği için kayıt normal kuyruğa düştü: normal poller alır, sticky kapanır.
        Assert.Equal(FlowOpResult.Ok, m.RecordTurnStarted(scheduled, "poll-normal", "worker-2", T0));
        Assert.False(m.IsSticky);
        // Aynı turn'ün sticky kopyası (yarışta iki yerde kalmış) artık başlatılamaz: çift çalıştırma yok.
        Assert.Equal(FlowOpResult.Stale, m.RecordTurnStarted(scheduled, "poll-sticky", "worker", T0, StickyQueue));
        Assert.Equal("poll-normal", m.Info.Turn.RequestId);
    }

    [Fact]
    public void Normal_turn_is_not_given_to_a_sticky_poller()
    {
        var m = StickyRun();
        Assert.Equal(FlowOpResult.Ok, m.ResetSticky());
        Signal(m);
        Assert.False(m.Info.Turn.Sticky);
        Assert.Equal(FlowOpResult.Stale, m.RecordTurnStarted(m.Info.Turn.ScheduledEventId, "poll-2", "worker", T0, StickyQueue));
    }

    [Fact]
    public void Schedule_to_start_timeout_moves_the_turn_to_the_normal_queue_without_counting_an_attempt()
    {
        var m = StickyRun();
        var timeout = StickyTimeout(Signal(m));
        long scheduled = m.Info.Turn.ScheduledEventId;

        Assert.Equal(FlowOpResult.Ok, m.FireAlarm(timeout, T0.AddSeconds(5)));
        var c = m.TakeChanges();
        var timedOut = c.Events.Single(e => e.EventType == EventType.WorkflowTaskTimedOut).WorkflowTaskTimedOutEventAttributes;
        Assert.Equal((scheduled, TimeoutType.ScheduleToStart), (timedOut.ScheduledEventId, timedOut.TimeoutType));
        Assert.False(m.IsSticky);
        Assert.Equal((1, "orders", false), (m.Info.Turn.Attempt, m.Info.Turn.TaskQueue, m.Info.Turn.Sticky));
        var dispatch = TurnDispatch(c);
        Assert.Equal(("orders", false), (dispatch.TaskQueue, dispatch.Sticky));

        // İkinci kez ya da başlamış turn için: bayat.
        Assert.Equal(FlowOpResult.Stale, m.FireAlarm(timeout, T0.AddSeconds(6)));
    }

    [Fact]
    public void Schedule_to_start_timeout_of_a_started_sticky_turn_is_stale()
    {
        var m = StickyRun();
        var timeout = StickyTimeout(Signal(m));
        Assert.Equal(FlowOpResult.Ok, m.RecordTurnStarted(m.Info.Turn.ScheduledEventId, "poll-2", "worker", T0, StickyQueue));
        m.TakeChanges();
        Assert.Equal(FlowOpResult.Stale, m.FireAlarm(timeout, T0.AddSeconds(5)));
        Assert.True(m.IsSticky);
    }

    [Fact]
    public void Failed_sticky_turn_clears_sticky_and_retries_on_the_normal_queue_as_the_first_attempt()
    {
        var m = StickyRun();
        Signal(m);
        Assert.Equal(FlowOpResult.Ok, m.RecordTurnStarted(m.Info.Turn.ScheduledEventId, "poll-2", "worker", T0, StickyQueue));
        Assert.Equal(FlowOpResult.Ok, m.FailTurnByRunner(m.Info.Turn.StartedEventId, WorkflowTaskFailedCause.NonDeterministicError, null, "worker", T0));
        Assert.False(m.IsSticky);
        Assert.Equal((1, "orders", false), (m.Info.Turn.Attempt, m.Info.Turn.TaskQueue, m.Info.Turn.Sticky));
    }

    [Fact]
    public void Reset_clears_sticky_and_is_stale_when_not_sticky()
    {
        var m = StickyRun();
        Assert.Equal(FlowOpResult.Ok, m.ResetSticky());
        Assert.False(m.IsSticky);
        Assert.Equal(FlowOpResult.Stale, m.ResetSticky());
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("orders")]          // normal kuyruğun kendisi
    [InlineData("/_sys/orders/1")]  // ayrılmış önek
    public void Completion_without_a_usable_sticky_queue_clears_sticky(string? queue)
    {
        var m = StickyRun();
        Signal(m);
        Assert.Equal(FlowOpResult.Ok, m.RecordTurnStarted(m.Info.Turn.ScheduledEventId, "poll-2", "worker", T0, StickyQueue));
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(m.Info.Turn.StartedEventId, new TurnCompletion([], "worker") { StickyQueue = queue }, T0));
        Assert.False(m.IsSticky);
    }

    [Fact]
    public void Sticky_schedule_to_start_defaults_when_not_given()
    {
        var m = StickyRun(TimeSpan.Zero);
        Assert.Equal(FlowMachine.DefaultStickyScheduleToStart, m.StickyScheduleToStart);
    }
}
