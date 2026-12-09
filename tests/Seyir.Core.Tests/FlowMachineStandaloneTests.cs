using Google.Protobuf.WellKnownTypes;
using Seyir.Core.Flows;
using Seyir.Core.Queues;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Command.V1;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.Failure.V1;
using Temporalio.Api.TaskQueue.V1;

namespace Seyir.Core.Tests;

/// <summary>Standalone activity: turn'süz tek step'li flow; step bitince yürütme o sonuçla kapanır.</summary>
public sealed class FlowMachineStandaloneTests
{
    private static readonly DateTimeOffset T0 = new(2026, 12, 1, 9, 0, 0, TimeSpan.Zero);
    private static readonly RealmId Realm = new(Guid.Parse("8c6b1e0e-3d1a-4b3f-9a52-0d8a2f1f7c11"));

    private static FlowMachine Start(TimeSpan delay = default, int maxAttempts = 0)
    {
        var activity = new StandaloneActivity(new ScheduleActivityTaskCommandAttributes
        {
            ActivityId = "pay-1",
            ActivityType = new ActivityType { Name = "Charge" },
            TaskQueue = new TaskQueue { Name = "payments" },
            StartToCloseTimeout = Duration.FromTimeSpan(TimeSpan.FromMinutes(1)),
            RetryPolicy = new RetryPolicy { MaximumAttempts = maxAttempts },
        }, delay);
        Assert.Null(FlowMachine.ValidateStandaloneActivity(activity));
        var m = FlowMachine.Start(new FlowStartRequest(Realm, FlowMachine.ActivityFlowId("pay-1"), "req", "Charge", "payments", null, null,
            TimeSpan.Zero, "client") { Activity = activity }, Guid.NewGuid(), Guid.NewGuid(), T0);
        return m;
    }

    private static long StepId(FlowMachine m) => m.Steps.Keys.Single();

    [Fact]
    public void Start_schedules_the_step_without_a_turn_and_completion_closes_the_execution()
    {
        var m = Start();
        var c = m.TakeChanges();
        Assert.True(m.IsStandaloneActivity);
        Assert.Null(m.Info.Turn);
        Assert.Single(c.Tasks, t => t.Kind == CellQueueKind.Dispatch && ((DispatchRecord)t.Record).Step is not null);
        long id = StepId(m);
        Assert.Equal(FlowOpResult.Ok, m.RecordStepStarted(id, "p", "w", T0, attempt: 1));
        var result = new Payloads { Payloads_ = { new Payload { Data = Google.Protobuf.ByteString.CopyFromUtf8("2") } } };
        Assert.Equal(FlowOpResult.Ok, m.CompleteStep(id, result, "w", T0.AddSeconds(1), attempt: 1));
        Assert.False(m.IsRunning);
        Assert.Equal((int)WorkflowExecutionStatus.Completed, m.Info.Status);
        Assert.Equal(result, m.Info.ActivityOutcome.Result);
        Assert.NotNull(m.Info.ActivityStep.StartedTime);
        Assert.Null(m.Info.Turn);
    }

    [Fact]
    public void Final_failure_closes_with_the_failure_as_outcome_and_last_failure()
    {
        var m = Start(maxAttempts: 1);
        long id = StepId(m);
        m.RecordStepStarted(id, "p", "w", T0, attempt: 1);
        m.FailStep(id, new Failure { Message = "boom", ApplicationFailureInfo = new ApplicationFailureInfo() }, "w", T0, attempt: 1);
        Assert.Equal((int)WorkflowExecutionStatus.Failed, m.Info.Status);
        Assert.Equal("boom", m.Info.ActivityOutcome.Failure.Message);
        Assert.Equal(RetryState.MaximumAttemptsReached, m.Info.ActivityOutcome.RetryState);
        Assert.Equal("boom", m.Info.ActivityStep.LastFailure.Message);
    }

    [Fact]
    public void Cancel_before_start_closes_immediately_and_after_start_waits_for_the_worker()
    {
        var waiting = Start();
        Assert.Equal(FlowOpResult.Ok, waiting.RequestCancelStandalone("no longer needed", "op", T0));
        Assert.Equal((int)WorkflowExecutionStatus.Canceled, waiting.Info.Status);
        Assert.Equal("no longer needed", waiting.Info.ActivityOutcome.Failure.Message);

        var running = Start();
        long id = StepId(running);
        running.RecordStepStarted(id, "p", "w", T0, attempt: 1);
        Assert.Equal(FlowOpResult.Rejected, running.CancelStep(id, null, "w", T0, attempt: 1));
        Assert.Equal(FlowOpResult.Ok, running.RequestCancelStandalone("stop", "op", T0));
        Assert.True(running.IsRunning);
        running.RecordStepHeartbeat(id, null, T0, out var signal, attempt: 1);
        Assert.True(signal.CancelRequested);
        Assert.Equal(FlowOpResult.Ok, running.CancelStep(id, null, "w", T0, attempt: 1));
        Assert.Equal((int)WorkflowExecutionStatus.Canceled, running.Info.Status);
    }

    [Fact]
    public void Terminate_records_a_terminated_outcome()
    {
        var m = Start();
        Assert.Equal(FlowOpResult.Ok, m.Terminate("cleanup", null, "op", T0));
        Assert.Equal((int)WorkflowExecutionStatus.Terminated, m.Info.Status);
        Assert.NotNull(m.Info.ActivityOutcome.Failure.TerminatedFailureInfo);
    }

    [Fact]
    public void Start_delay_holds_the_first_dispatch_and_can_be_changed()
    {
        var m = Start(delay: TimeSpan.FromSeconds(30));
        var c = m.TakeChanges();
        Assert.DoesNotContain(c.Tasks, t => t.Kind == CellQueueKind.Dispatch && ((DispatchRecord)t.Record).Step is not null);
        long id = StepId(m);
        Assert.Equal(T0.AddSeconds(30), m.Steps[id].RetryAt.ToDateTimeOffset());
        Assert.Equal(FlowOpResult.Ok, m.UpdateStepOptions(new StepSelector(All: true),
            new Temporalio.Api.Activity.V1.ActivityOptions { StartDelay = Duration.FromTimeSpan(TimeSpan.FromSeconds(5)) }, ["start_delay"], false,
            T0.AddSeconds(1), out var updated));
        Assert.Equal(TimeSpan.FromSeconds(5), updated!.StartDelay.ToTimeSpan());
        Assert.Equal(T0.AddSeconds(5), m.Steps[id].RetryAt.ToDateTimeOffset());
    }

    [Fact]
    public void Activity_flow_ids_live_in_their_own_space()
    {
        string flowId = FlowMachine.ActivityFlowId("order-1");
        Assert.NotEqual("order-1", flowId);
        Assert.True(FlowMachine.IsActivityFlowId(flowId));
        Assert.Equal("order-1", FlowMachine.ActivityIdOf(flowId));
        Assert.False(FlowMachine.IsActivityFlowId("order-1"));
    }

    [Fact]
    public void Workflow_operations_do_not_open_a_turn_on_an_activity()
    {
        var m = Start();
        m.TakeChanges();
        Assert.Equal(FlowOpResult.Stale, m.Signal("s", null, null, "op", "r1", T0));
        Assert.Equal(FlowOpResult.Stale, m.RequestCancel("x", "op", T0));
        Assert.Equal(FlowOpResult.Stale, m.RequestTurnForUpdate(T0));
        Assert.Null(m.Info.Turn);
    }

    [Fact]
    public void Retry_policy_change_and_reset_keep_the_start_delay()
    {
        var m = Start(delay: TimeSpan.FromSeconds(30));
        long id = StepId(m);
        m.UpdateStepOptions(new StepSelector(All: true), new Temporalio.Api.Activity.V1.ActivityOptions { RetryPolicy = new RetryPolicy { MaximumAttempts = 3 } },
            ["retry_policy.maximum_attempts"], false, T0.AddSeconds(1), out _);
        Assert.Equal(T0.AddSeconds(30), m.Steps[id].RetryAt.ToDateTimeOffset());
        m.ResetSteps(new StepSelector(All: true), false, false, TimeSpan.Zero, false, T0.AddSeconds(2));
        Assert.Equal(T0.AddSeconds(30), m.Steps[id].RetryAt.ToDateTimeOffset());
        Assert.Equal(T0.AddSeconds(30), m.Info.ExecutionTime.ToDateTimeOffset());
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    public void Reset_of_a_running_attempt_starts_over_from_the_first_attempt(bool timesOut, bool nonRetryable)
    {
        // Temporal (chasm activity, TransitionResetAttemptFailedToScheduled): deneme hangi hatayla biterse bitsin sonraki
        // deneme 1'dir ve geri çekilme beklenmez; yeniden deneme hakkı kalmamış olsa da.
        var m = Start(maxAttempts: 2);
        long id = StepId(m);
        m.RecordStepStarted(id, "p1", "w", T0, attempt: 1);
        m.FailStep(id, Boom(), "w", T0, attempt: 1);
        m.FireAlarm(Retry(m), T0.AddSeconds(2));
        m.RecordStepStarted(id, "p2", "w", T0.AddSeconds(2), attempt: 2);
        var oldTimeout = Alarm(m, a => a.StepTimeout is { TimeoutType: (int)TimeoutType.StartToClose });

        Assert.Equal(FlowOpResult.Ok, m.ResetSteps(new StepSelector(All: true), false, false, TimeSpan.Zero, false, T0.AddSeconds(3)));
        Assert.Equal(2, m.Steps[id].Attempt); // çalışan denemenin jetonu geçerli kalır
        m.TakeChanges();

        var end = T0.AddSeconds(timesOut ? 62 : 5);
        if (timesOut)
        {
            Assert.Equal(FlowOpResult.Ok, m.FireAlarm(oldTimeout, end));
        }
        else
        {
            var failure = Boom();
            failure.ApplicationFailureInfo.NonRetryable = nonRetryable;
            Assert.Equal(FlowOpResult.Ok, m.FailStep(id, failure, "w", end, attempt: 2));
        }
        Assert.True(m.IsRunning);
        Assert.Equal(1, m.Steps[id].Attempt);
        Assert.Equal(end, m.Steps[id].RetryAt.ToDateTimeOffset());
        Assert.False(m.Steps[id].ResetRequested);

        Assert.Equal(FlowOpResult.Ok, m.FireAlarm(Retry(m), end));
        Assert.Single(m.TakeChanges().Tasks, t => t.Kind == CellQueueKind.Dispatch && ((DispatchRecord)t.Record).Step is { Attempt: 1 });
        Assert.Equal(FlowOpResult.Ok, m.RecordStepStarted(id, "p3", "w", end, attempt: 1));
        Assert.Equal(FlowOpResult.Ok, m.FailStep(id, Boom(), "w", end, attempt: 1));
        Assert.Equal(2, m.Steps[id].Attempt); // sıfırlama bir kez uygulanır: bundan sonrası olağan yeniden deneme
    }

    [Fact]
    public void Reset_with_keep_paused_waits_as_the_first_attempt()
    {
        var m = Start();
        long id = StepId(m);
        m.RecordStepStarted(id, "p1", "w", T0, attempt: 1);
        m.PauseSteps(new StepSelector(All: true), "op", "", T0);
        m.ResetSteps(new StepSelector(All: true), false, keepPaused: true, TimeSpan.Zero, false, T0);
        m.TakeChanges();
        m.FailStep(id, Boom(), "w", T0.AddSeconds(1), attempt: 1);
        m.FireAlarm(Retry(m), T0.AddSeconds(1));
        Assert.Equal(1, m.Steps[id].Attempt);
        Assert.DoesNotContain(m.TakeChanges().Tasks, t => t.Kind == CellQueueKind.Dispatch);
        m.UnpauseSteps(new StepSelector(All: true), false, false, TimeSpan.Zero, T0.AddSeconds(2));
        Assert.Single(m.TakeChanges().Tasks, t => t.Kind == CellQueueKind.Dispatch && ((DispatchRecord)t.Record).Step is { Attempt: 1 });
    }

    [Fact]
    public void Cancel_request_wins_over_a_pending_reset()
    {
        var m = Start();
        long id = StepId(m);
        m.RecordStepStarted(id, "p", "w", T0, attempt: 1);
        m.ResetSteps(new StepSelector(All: true), false, false, TimeSpan.Zero, false, T0);
        m.RequestCancelStandalone("stop", "op", T0);
        m.FailStep(id, Boom(), "w", T0.AddSeconds(1), attempt: 1);
        Assert.Equal((int)WorkflowExecutionStatus.Failed, m.Info.Status);
    }

    private static Failure Boom() => new() { Message = "boom", ApplicationFailureInfo = new ApplicationFailureInfo() };

    private static AlarmRecord Retry(FlowMachine m) => Alarm(m, a => a.StepRetry is not null);

    private static AlarmRecord Alarm(FlowMachine m, Func<AlarmRecord, bool> match) =>
        m.TakeChanges().Tasks.Where(t => t.Kind == CellQueueKind.Alarm).Select(t => (AlarmRecord)t.Record).Single(match);
}
