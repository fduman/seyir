using Google.Protobuf.WellKnownTypes;
using Seyir.Core.Cells;
using Seyir.Core.Flows;
using Seyir.Core.Ports;
using Seyir.Core.Queues;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Command.V1;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.TaskQueue.V1;

namespace Seyir.Core.Tests;

/// <summary>
/// Eager activity (Temporal: request_eager_execution, RespondWorkflowTaskCompletedResponse.activity_tasks): turn'ü tamamlayan
/// yazıda activity başlatılır; dağıtım ve ScheduleToStart süresi yazılmaz.
/// </summary>
public sealed class FlowMachineEagerActivityTests
{
    private static readonly DateTimeOffset T0 = new(2026, 12, 9, 9, 0, 0, TimeSpan.Zero);
    private static readonly RealmId Realm = new(Guid.Parse("8c6b1e0e-3d1a-4b3f-9a52-0d8a2f1f7c11"));

    private static FlowMachine StartedTurn(out long startedEventId)
    {
        var m = FlowMachine.Start(new FlowStartRequest(Realm, "order-1", "req-1", "OrderFlow", "orders", Input: null, RunTimeout: null,
            TurnTimeout: TimeSpan.FromSeconds(10), Identity: "client"), Guid.NewGuid(), Guid.NewGuid(), T0);
        Assert.Equal(FlowOpResult.Ok, m.RecordTurnStarted(m.Info.Turn.ScheduledEventId, "poll-1", "worker", T0));
        startedEventId = m.Info.Turn.StartedEventId;
        m.TakeChanges();
        return m;
    }

    private static Command Schedule(string id, bool eager = true, string? taskQueue = null, TimeSpan? scheduleToClose = null, TimeSpan? scheduleToStart = null)
    {
        var a = new ScheduleActivityTaskCommandAttributes
        {
            ActivityId = id,
            ActivityType = new ActivityType { Name = "Charge" },
            StartToCloseTimeout = Duration.FromTimeSpan(TimeSpan.FromMinutes(1)),
            RequestEagerExecution = eager,
        };
        if (taskQueue is not null)
        {
            a.TaskQueue = new TaskQueue { Name = taskQueue };
        }
        if (scheduleToClose is { } total)
        {
            a.ScheduleToCloseTimeout = Duration.FromTimeSpan(total);
        }
        if (scheduleToStart is { } toStart)
        {
            a.ScheduleToStartTimeout = Duration.FromTimeSpan(toStart);
        }
        return new Command { CommandType = CommandType.ScheduleActivityTask, ScheduleActivityTaskCommandAttributes = a };
    }

    private static TurnCompletion Turn(bool eager, params Command[] commands) => new(commands, "worker") { EagerActivities = eager };

    private static bool IsStepDispatch(PendingTask t) => t.Kind == CellQueueKind.Dispatch && ((DispatchRecord)t.Record).Step is not null;

    private static IEnumerable<int> StepTimeouts(FlowChanges c) => c.Tasks
        .Where(t => t.Kind == CellQueueKind.Alarm && ((AlarmRecord)t.Record).StepTimeout is not null)
        .Select(t => ((AlarmRecord)t.Record).StepTimeout.TimeoutType);

    [Fact]
    public void Eager_activity_is_started_in_the_completing_write_without_dispatch()
    {
        var m = StartedTurn(out long started);

        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(started,
            Turn(true, Schedule("a1", scheduleToClose: TimeSpan.FromMinutes(5), scheduleToStart: TimeSpan.FromMinutes(2))), T0));
        var c = m.TakeChanges();

        var step = Assert.Single(m.LastEagerSteps);
        Assert.NotNull(step.StartedTime);
        Assert.Equal(T0, step.StartedTime.ToDateTimeOffset());
        Assert.NotNull(m.Steps[step.ScheduledEventId].StartedTime);
        // Olay olarak yalnızca zamanlama: ActivityTaskStarted sonuçla birlikte yazılır (normal yolla aynı).
        Assert.Equal(new[] { EventType.WorkflowTaskCompleted, EventType.ActivityTaskScheduled }, c.Events.Select(e => e.EventType));
        Assert.DoesNotContain(c.Tasks, IsStepDispatch);
        Assert.Equal(
            new[] { (int)TimeoutType.ScheduleToClose, (int)TimeoutType.StartToClose }.Order(),
            StepTimeouts(c).Order());
        Assert.Contains(step.ScheduledEventId, c.UpsertSteps);

        Assert.Equal(FlowOpResult.Ok, m.CompleteStep(step.ScheduledEventId, null, "worker", T0.AddSeconds(1), attempt: 1));
        var done = m.TakeChanges();
        Assert.Equal(EventType.ActivityTaskStarted, done.Events[0].EventType);
        Assert.Equal(FlowMachine.EagerStepRequestId, done.Events[0].ActivityTaskStartedEventAttributes.RequestId);
    }

    [Theory]
    [InlineData(false, true, null)]     // sunucuda kapalı
    [InlineData(true, false, null)]     // worker istemedi
    [InlineData(true, true, "other")]   // başka task queue (Temporal da eager vermez)
    public void Activity_goes_through_the_lane_when_eager_does_not_apply(bool serverEager, bool requested, string? taskQueue)
    {
        var m = StartedTurn(out long started);

        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(started, Turn(serverEager, Schedule("a1", requested, taskQueue)), T0));
        var c = m.TakeChanges();

        Assert.Empty(m.LastEagerSteps);
        Assert.Contains(c.Tasks, IsStepDispatch);
        Assert.Null(m.Steps.Values.Single().StartedTime);
    }

    [Fact]
    public void Same_task_queue_given_explicitly_is_eager()
    {
        var m = StartedTurn(out long started);

        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(started, Turn(true, Schedule("a1", taskQueue: "orders")), T0));

        Assert.Single(m.LastEagerSteps);
        Assert.DoesNotContain(m.TakeChanges().Tasks, IsStepDispatch);
    }

    [Fact]
    public void Activity_of_a_flow_closed_in_the_same_turn_is_not_started()
    {
        var m = StartedTurn(out long started);
        var complete = new Command
        {
            CommandType = CommandType.CompleteWorkflowExecution,
            CompleteWorkflowExecutionCommandAttributes = new CompleteWorkflowExecutionCommandAttributes(),
        };

        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(started, Turn(true, Schedule("a1"), complete), T0));

        Assert.Empty(m.LastEagerSteps);
        Assert.False(m.IsRunning);
    }

    [Fact]
    public void Eager_steps_are_reported_only_for_the_last_completion()
    {
        var m = StartedTurn(out long started);
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(started, Turn(true, Schedule("a1")), T0));
        Assert.Single(m.LastEagerSteps);

        long scheduled = m.Steps.Keys.Single();
        Assert.Equal(FlowOpResult.Ok, m.CompleteStep(scheduled, null, "worker", T0.AddSeconds(1)));
        m.TakeChanges();
        Assert.Equal(FlowOpResult.Ok, m.RecordTurnStarted(m.Info.Turn.ScheduledEventId, "poll-2", "worker", T0.AddSeconds(2)));
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(m.Info.Turn.StartedEventId, Turn(true), T0.AddSeconds(3)));

        Assert.Empty(m.LastEagerSteps);
    }
}
