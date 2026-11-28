using Google.Protobuf;
using Seyir.Core.Flows;
using Seyir.Core.Queues;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Command.V1;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.Failure.V1;

namespace Seyir.Core.Tests;

/// <summary>
/// Local activity'nin sunucu yanı: turn uzatma (ForceCreateNewWorkflowTask, Temporal: WT heartbeat) ve marker'lar.
/// </summary>
public sealed class FlowMachineHeartbeatTests
{
    private static readonly DateTimeOffset T0 = new(2026, 11, 28, 9, 0, 0, TimeSpan.Zero);
    private static readonly RealmId Realm = new(Guid.Parse("2f4a6c8e-0b1d-4e3f-a5c7-9d1e3f5a7b9c"));

    private static FlowMachine Started(FlowMachineLimits? limits = null)
    {
        var m = FlowMachine.Start(new FlowStartRequest(Realm, "order-1", "req-1", "OrderFlow", "orders", null, null, TimeSpan.FromSeconds(10), "client"),
            Guid.NewGuid(), Guid.NewGuid(), T0, limits);
        m.TakeChanges();
        return m;
    }

    private static long StartTurn(FlowMachine m, DateTimeOffset at)
    {
        Assert.Equal(FlowOpResult.Ok, m.RecordTurnStarted(m.Info.Turn!.ScheduledEventId, $"poll-{at.Ticks}", "worker", at));
        return m.Info.Turn.StartedEventId;
    }

    private static TurnCompletion Heartbeat() => new([], "worker") { ForceNewTurn = true };

    [Fact]
    public void Heartbeat_completes_the_turn_and_schedules_the_next_with_the_first_time()
    {
        var m = Started();
        long started = StartTurn(m, T0);
        m.TakeChanges();
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(started, Heartbeat(), T0.AddSeconds(8)));
        var events = m.TakeChanges().Events;
        Assert.Equal([EventType.WorkflowTaskCompleted, EventType.WorkflowTaskScheduled], events.Select(e => e.EventType));
        Assert.Equal((1, T0), (m.Info.Turn!.Attempt, m.Info.Turn.OriginalScheduledTime.ToDateTimeOffset()));

        // Komut gelirse zincir kırılır: yeni turn kendi zamanından sayar.
        started = StartTurn(m, T0.AddSeconds(9));
        var marker = new Command
        {
            CommandType = CommandType.RecordMarker,
            RecordMarkerCommandAttributes = new RecordMarkerCommandAttributes { MarkerName = "core_local_activity" },
        };
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(started, Heartbeat() with { Commands = [marker] }, T0.AddSeconds(10)));
        Assert.Equal(T0.AddSeconds(10), m.Info.Turn!.OriginalScheduledTime.ToDateTimeOffset());
    }

    [Fact]
    public void Heartbeats_beyond_the_limit_time_out_the_turn_on_the_normal_queue()
    {
        var m = Started(new FlowMachineLimits { MaxTurnHeartbeat = TimeSpan.FromMinutes(1) });
        var at = T0;
        for (int i = 0; i < 6; i++) // her 10 sn bir uzatma: 60 sn'ye kadar kabul
        {
            long s = StartTurn(m, at);
            at = at.AddSeconds(10);
            Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(s, Heartbeat() with { StickyQueue = "worker-1-sticky" }, at));
        }
        Assert.True(m.Info.Turn!.Sticky);
        m.TakeChanges();

        long started = StartTurn(m, at);
        Assert.Equal(FlowOpResult.Rejected, m.CompleteTurn(started, Heartbeat() with { StickyQueue = "worker-1-sticky" }, at.AddSeconds(10)));
        Assert.True(m.LastRejection!.Value.HeartbeatTimedOut);
        var events = m.TakeChanges().Events;
        Assert.Equal([EventType.WorkflowTaskStarted, EventType.WorkflowTaskTimedOut, EventType.WorkflowTaskScheduled], events.Select(e => e.EventType));
        Assert.Equal(TimeoutType.StartToClose, events[1].WorkflowTaskTimedOutEventAttributes.TimeoutType);
        Assert.False(m.Info.Turn!.Sticky); // normal kuyrukta, baştan replay
        Assert.Equal("orders", m.Info.Turn.TaskQueue);
        Assert.Equal(at.AddSeconds(10), m.Info.Turn.OriginalScheduledTime.ToDateTimeOffset());
    }

    [Fact]
    public void Returned_turn_is_started_in_the_same_write_without_dispatch()
    {
        var m = Started();
        long started = StartTurn(m, T0);
        m.TakeChanges();
        var completion = Heartbeat() with { ReturnNewTurn = true, StickyQueue = "worker-1-sticky" };
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(started, completion, T0.AddSeconds(8)));
        Assert.True(m.LastTurnStartedInline);
        var changes = m.TakeChanges();
        Assert.Equal([EventType.WorkflowTaskCompleted, EventType.WorkflowTaskScheduled, EventType.WorkflowTaskStarted],
            changes.Events.Select(e => e.EventType));
        Assert.Equal(("request-from-RespondWorkflowTaskCompleted", "worker"),
            (changes.Events[2].WorkflowTaskStartedEventAttributes.RequestId, changes.Events[2].WorkflowTaskStartedEventAttributes.Identity));
        // Kuyruğa gitmez, başlama süresi yok; yalnızca tamamlama süresi.
        Assert.DoesNotContain(changes.Tasks, t => t.Kind == CellQueueKind.Dispatch);
        Assert.Single(changes.Tasks, t => t.Record is AlarmRecord { TurnTimeout: not null });
        Assert.Contains(changes.Tasks, t => t.Record is AlarmRecord { TurnTimeout.TimeoutType: (int)TimeoutType.StartToClose });
        Assert.True(m.Info.Turn!.Sticky); // worker'ın kendi kuyruğunda kalır
        Assert.Equal(m.Info.Turn.StartedEventId, changes.Events[2].EventId);
    }

    [Fact]
    public void Nothing_is_returned_when_no_new_turn_is_needed()
    {
        var m = Started();
        long started = StartTurn(m, T0);
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(started, new TurnCompletion([], "worker") { ReturnNewTurn = true }, T0.AddSeconds(1)));
        Assert.False(m.LastTurnStartedInline);
        Assert.Null(m.Info.Turn);
    }

    [Fact]
    public void Heartbeat_does_not_schedule_a_turn_when_the_workflow_closes()
    {
        var m = Started();
        long started = StartTurn(m, T0);
        var close = new Command { CommandType = CommandType.CompleteWorkflowExecution, CompleteWorkflowExecutionCommandAttributes = new() };
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(started, Heartbeat() with { Commands = [close] }, T0.AddSeconds(1)));
        Assert.False(m.IsRunning);
        Assert.Null(m.Info.Turn);
    }

    [Fact]
    public void Marker_size_counts_only_its_details()
    {
        var m = Started(new FlowMachineLimits { MaxPayloadBytes = 1_000 });
        long started = StartTurn(m, T0);
        // Büyük hata (yığın izi) ama küçük ayrıntılar: Temporal gibi kabul.
        var marker = new RecordMarkerCommandAttributes
        {
            MarkerName = "core_local_activity",
            Failure = new Failure { Message = "patladı", StackTrace = new string('x', 5_000) },
        };
        marker.Details["data"] = new Payloads { Payloads_ = { new Payload { Data = ByteString.CopyFrom(new byte[100]) } } };
        var command = new Command { CommandType = CommandType.RecordMarker, RecordMarkerCommandAttributes = marker };
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(started, new TurnCompletion([command], "worker"), T0));
    }

    [Fact]
    public void Marker_name_longer_than_the_id_limit_is_rejected()
    {
        var m = Started();
        long started = StartTurn(m, T0);
        var command = new Command
        {
            CommandType = CommandType.RecordMarker,
            RecordMarkerCommandAttributes = new RecordMarkerCommandAttributes { MarkerName = new string('m', 1_001) },
        };
        Assert.Equal(FlowOpResult.Rejected, m.CompleteTurn(started, new TurnCompletion([command], "worker"), T0));
        Assert.Equal(WorkflowTaskFailedCause.BadRecordMarkerAttributes, m.LastRejection!.Value.Cause);
    }
}
