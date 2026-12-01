using Google.Protobuf.WellKnownTypes;
using Seyir.Core.Flows;
using Seyir.Core.Queues;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Command.V1;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;

namespace Seyir.Core.Tests;

/// <summary>Continue-as-new, ilk turn gecikmesi ve zincir boyu süre (Temporal semantiği).</summary>
public sealed class FlowMachineContinueAsNewTests
{
    private static readonly DateTimeOffset T0 = new(2026, 11, 28, 9, 0, 0, TimeSpan.Zero);
    private static readonly RealmId Realm = new(Guid.Parse("8c6b1e0e-3d1a-4b3f-9a52-0d8a2f1f7c11"));

    private static FlowStartRequest Request(TimeSpan? runTimeout = null) =>
        new(Realm, "order-1", "req-1", "OrderFlow", "orders", null, runTimeout, TimeSpan.FromSeconds(10), "client");

    private static Command ContinueAsNew(Action<ContinueAsNewWorkflowExecutionCommandAttributes>? configure = null)
    {
        var attrs = new ContinueAsNewWorkflowExecutionCommandAttributes();
        configure?.Invoke(attrs);
        return new Command { CommandType = CommandType.ContinueAsNewWorkflowExecution, ContinueAsNewWorkflowExecutionCommandAttributes = attrs };
    }

    private static FlowMachine Running(FlowStartRequest? request = null)
    {
        var m = FlowMachine.Start(request ?? Request(), Guid.NewGuid(), Guid.NewGuid(), T0);
        Assert.Equal(FlowOpResult.Ok, m.RecordTurnStarted(m.Info.Turn.ScheduledEventId, "poll-1", "worker", T0));
        m.TakeChanges();
        return m;
    }

    private static IEnumerable<AlarmRecord> Alarms(FlowChanges c) =>
        c.Tasks.Where(t => t.Kind == CellQueueKind.Alarm).Select(t => (AlarmRecord)t.Record);

    [Fact]
    public void Continue_as_new_closes_the_run_and_describes_its_successor()
    {
        var m = Running(Request(runTimeout: TimeSpan.FromHours(1)));
        var input = new Payloads { Payloads_ = { new Payload { Data = Google.Protobuf.ByteString.CopyFromUtf8("2") } } };
        var command = ContinueAsNew(a =>
        {
            a.Input = input;
            a.BackoffStartInterval = Duration.FromTimeSpan(TimeSpan.FromSeconds(30));
        });
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(m.Info.Turn.StartedEventId, new TurnCompletion([command], "worker"), T0));

        var closing = m.TakeChanges().Events[^1];
        Assert.Equal(EventType.WorkflowExecutionContinuedAsNew, closing.EventType);
        Assert.Equal((int)WorkflowExecutionStatus.ContinuedAsNew, m.Info.Status);
        var attrs = closing.WorkflowExecutionContinuedAsNewEventAttributes;
        Assert.Equal("OrderFlow", attrs.WorkflowType.Name); // boş: önceki run'dan
        Assert.Equal("orders", attrs.TaskQueue.Name);
        Assert.Equal(TimeSpan.FromHours(1), attrs.WorkflowRunTimeout.ToTimeSpan());

        var successor = m.TakeSuccessor();
        Assert.NotNull(successor);
        Assert.Null(m.TakeSuccessor()); // bir kez alınır
        Assert.Equal(attrs.NewExecutionRunId, successor.RunId.ToString());
        Assert.Equal(input, successor.Request.Input);
        Assert.Equal(TimeSpan.FromSeconds(30), successor.Request.FirstTurnDelay);
        Assert.Equal(m.Info.RunId, successor.Request.Continuation!.PreviousRunId.ToString());
        Assert.Equal(m.Info.RunId, successor.Request.Continuation.FirstRunId.ToString());
    }

    [Fact]
    public void Successor_waits_for_its_backoff_and_buffers_signals_meanwhile()
    {
        var m = Running();
        m.CompleteTurn(m.Info.Turn.StartedEventId, new TurnCompletion(
            [ContinueAsNew(a => a.BackoffStartInterval = Duration.FromTimeSpan(TimeSpan.FromSeconds(30)))], "worker"), T0);
        var successor = m.TakeSuccessor()!;

        var next = FlowMachine.Start(successor.Request, successor.RunId, Guid.NewGuid(), T0);
        var born = next.TakeChanges();
        Assert.Equal([EventType.WorkflowExecutionStarted], born.Events.Select(e => e.EventType)); // turn yok
        Assert.Equal(TimeSpan.FromSeconds(30), born.Events[0].WorkflowExecutionStartedEventAttributes.FirstWorkflowTaskBackoff.ToTimeSpan());
        Assert.DoesNotContain(born.Tasks, t => t.Kind == CellQueueKind.Dispatch);
        Assert.True(((WaitReason)next.Info.WaitReasons).HasFlag(WaitReason.FirstTurnBackoff));
        var firstTurn = Alarms(born).Single(a => a.FirstTurn is not null);

        // Geri çekilmede gelen signal journal'a yazılır ama turn açmaz.
        Assert.Equal(FlowOpResult.Ok, next.Signal("wake", null, null, "client", "s-1", T0.AddSeconds(5)));
        Assert.Equal([EventType.WorkflowExecutionSignaled], next.TakeChanges().Events.Select(e => e.EventType));
        Assert.Null(next.Info.Turn);

        Assert.Equal(FlowOpResult.Ok, next.FireAlarm(firstTurn, T0.AddSeconds(30)));
        var opened = next.TakeChanges();
        Assert.Equal([EventType.WorkflowTaskScheduled], opened.Events.Select(e => e.EventType));
        Assert.Contains(opened.Tasks, t => t.Kind == CellQueueKind.Dispatch);
        Assert.Equal(FlowOpResult.Stale, next.FireAlarm(firstTurn, T0.AddSeconds(30))); // yinelenen alarm
    }

    [Fact]
    public void Execution_timeout_spans_the_chain_and_bounds_every_run()
    {
        var request = Request(runTimeout: TimeSpan.FromHours(10)) with { ExecutionTimeout = TimeSpan.FromHours(2) };
        var first = FlowMachine.Start(request, Guid.NewGuid(), Guid.NewGuid(), T0);
        var born = first.TakeChanges();
        // Run alarmı zincirin bitişinde (2 sa), 10 sa'te değil.
        Assert.Equal(T0.AddHours(2), born.Tasks.Single(t => t.Kind == CellQueueKind.Alarm && ((AlarmRecord)t.Record).RunTimeout is not null).FireAt);
        Assert.Equal(T0.AddHours(2), first.Info.ExecutionExpirationTime.ToDateTimeOffset());

        first.RecordTurnStarted(first.Info.Turn.ScheduledEventId, "p", "w", T0.AddHours(1));
        first.CompleteTurn(first.Info.Turn.StartedEventId, new TurnCompletion([ContinueAsNew()], "w"), T0.AddHours(1));
        var successor = first.TakeSuccessor()!;
        var second = FlowMachine.Start(successor.Request, successor.RunId, Guid.NewGuid(), T0.AddHours(1));
        var secondBorn = second.TakeChanges();
        Assert.Equal(T0.AddHours(2), second.Info.ExecutionExpirationTime.ToDateTimeOffset()); // devralındı
        Assert.Equal(T0.AddHours(2), secondBorn.Tasks.Single(t => t.Kind == CellQueueKind.Alarm).FireAt);
        Assert.Equal(first.Info.RunId, second.Info.FirstRunId);
    }

    [Fact]
    public void Continue_as_new_must_be_last_and_rejects_unsupported_options()
    {
        var m = Running();
        var marker = new Command
        {
            CommandType = CommandType.RecordMarker,
            RecordMarkerCommandAttributes = new RecordMarkerCommandAttributes { MarkerName = "m" },
        };
        Assert.Equal(FlowOpResult.Rejected, m.CompleteTurn(m.Info.Turn.StartedEventId, new TurnCompletion([ContinueAsNew(), marker], "w"), T0));
        Assert.Equal(WorkflowTaskFailedCause.BadContinueAsNewAttributes, m.LastRejection!.Value.Cause);

        var n = Running();
        var badCron = ContinueAsNew(a => a.CronSchedule = "0 0 30 2 *"); // hiç tetiklenmez
        Assert.Equal(FlowOpResult.Rejected, n.CompleteTurn(n.Info.Turn.StartedEventId, new TurnCompletion([badCron], "w"), T0));
        Assert.Equal(WorkflowTaskFailedCause.BadContinueAsNewAttributes, n.LastRejection!.Value.Cause);
        Assert.Null(n.TakeSuccessor());

        var o = Running();
        var withSearch = ContinueAsNew(a => a.SearchAttributes = new SearchAttributes { IndexedFields = { ["k"] = new Payload() } });
        var completion = new TurnCompletion([withSearch], "w") { SearchAttributeSchema = Seyir.Core.Visibility.SearchAttributeSchema.Empty };
        Assert.Equal(FlowOpResult.Rejected, o.CompleteTurn(o.Info.Turn.StartedEventId, completion, T0));
        Assert.Equal(WorkflowTaskFailedCause.BadSearchAttributes, o.LastRejection!.Value.Cause);
        Assert.Equal("search attribute k is not defined", o.LastRejection!.Value.Message);
    }

    [Fact]
    public void Execution_timeout_counts_from_the_start_not_from_the_end_of_the_delay()
    {
        var request = Request() with { ExecutionTimeout = TimeSpan.FromHours(1), FirstTurnDelay = TimeSpan.FromHours(2) };
        var m = FlowMachine.Start(request, Guid.NewGuid(), Guid.NewGuid(), T0);
        var born = m.TakeChanges();
        Assert.Equal(T0.AddHours(1), m.Info.ExecutionExpirationTime.ToDateTimeOffset());
        Assert.Equal(TimeSpan.FromHours(1), m.Info.RunTimeout.ToTimeSpan()); // run süresi zincir süresine eşitlendi
        // Zincir ilk turn'den önce biter (Temporal ile aynı).
        Assert.Equal(T0.AddHours(1), born.Tasks.Single(t => t.Kind == CellQueueKind.Alarm && ((AlarmRecord)t.Record).RunTimeout is not null).FireAt);
    }

    [Fact]
    public void Oversized_continue_as_new_payloads_terminate_the_run()
    {
        var m = Running();
        Payloads Big() => new() { Payloads_ = { new Payload { Data = Google.Protobuf.ByteString.CopyFrom(new byte[FlowMachineLimits.Default.MaxPayloadBytes - 64]) } } };
        var command = ContinueAsNew(a =>
        {
            a.Input = Big();
            a.LastCompletionResult = Big();
            a.Header = new Header { Fields = { ["h"] = new Payload { Data = Google.Protobuf.ByteString.CopyFrom(new byte[1024 * 1024]) } } };
        });
        Assert.Equal(FlowOpResult.Rejected, m.CompleteTurn(m.Info.Turn.StartedEventId, new TurnCompletion([command], "w"), T0));
        Assert.Equal((int)WorkflowExecutionStatus.Terminated, m.Info.Status); // toplam sınır aşıldı
        Assert.Null(m.TakeSuccessor());
    }

    [Fact]
    public void Start_delay_postpones_the_first_turn()
    {
        var m = FlowMachine.Start(Request() with { FirstTurnDelay = TimeSpan.FromMinutes(5) }, Guid.NewGuid(), Guid.NewGuid(), T0);
        var born = m.TakeChanges();
        Assert.Null(m.Info.Turn);
        Assert.Equal(T0.AddMinutes(5), born.Tasks.Single(t => t.Kind == CellQueueKind.Alarm).FireAt);
        Assert.Equal(T0.AddMinutes(5), m.Info.ExecutionTime.ToDateTimeOffset());

        // Gecikmede iptal isteği de turn açmaz; sonlandırma doğrudan kapatır.
        m.RequestCancel("dur", "client", T0);
        Assert.Null(m.Info.Turn);
        Assert.Equal(FlowOpResult.Ok, m.Terminate("bitti", null, "operator", T0));
        Assert.Equal(FlowOpResult.Closed, m.FireAlarm(Alarms(born).Single(), T0.AddMinutes(5)));
    }
}
