using Google.Protobuf.WellKnownTypes;
using Seyir.Core;
using Seyir.Core.Flows;
using Seyir.Core.Nexus;
using Seyir.Features.WorkflowApi;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Command.V1;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;

namespace Seyir.Engine.Tests;

/// <summary>DescribeWorkflowExecution yanıtının makine durumundan üretilmesi.</summary>
public sealed class FlowDescriptionTests
{
    private static readonly DateTimeOffset T0 = new(2026, 11, 28, 9, 0, 0, TimeSpan.Zero);
    private static readonly RealmId Realm = new(Guid.Parse("8c6b1e0e-3d1a-4b3f-9a52-0d8a2f1f7c11"));

    /// <summary>İki activity zamanlanmış flow: biri başlamış, diğeri lane'de.</summary>
    private static (FlowMachine Machine, long Started) WithActivities()
    {
        var m = FlowMachine.Start(new FlowStartRequest(Realm, "order-1", "req-1", "OrderFlow", "orders", null, TimeSpan.FromHours(1),
            TimeSpan.FromSeconds(10), "client"), Guid.NewGuid(), Guid.NewGuid(), T0);
        m.RecordTurnStarted(m.Info.Turn.ScheduledEventId, "p", "worker", T0);
        Command Schedule(string id) => new()
        {
            CommandType = CommandType.ScheduleActivityTask,
            ScheduleActivityTaskCommandAttributes = new ScheduleActivityTaskCommandAttributes
            {
                ActivityId = id,
                ActivityType = new ActivityType { Name = "Charge" },
                ScheduleToCloseTimeout = Duration.FromTimeSpan(TimeSpan.FromMinutes(5)),
                RetryPolicy = new RetryPolicy { MaximumAttempts = 4 },
            },
        };
        m.CompleteTurn(m.Info.Turn.StartedEventId, new TurnCompletion([Schedule("a"), Schedule("b")], "worker"), T0);
        var ids = m.Steps.Keys.Order().ToArray();
        m.RecordStepStarted(ids[0], "p-a", "activity-worker", T0.AddSeconds(1));
        m.TakeChanges();
        return (m, ids[0]);
    }

    [Fact]
    public void Running_flow_reports_pending_activities_and_configuration()
    {
        var (m, _) = WithActivities();
        var d = FlowDescription.Of(m);

        Assert.Equal(WorkflowExecutionStatus.Running, d.WorkflowExecutionInfo.Status);
        Assert.Equal("OrderFlow", d.WorkflowExecutionInfo.Type.Name);
        Assert.Equal(m.NextEventId - 1, d.WorkflowExecutionInfo.HistoryLength);
        Assert.Null(d.WorkflowExecutionInfo.CloseTime);
        Assert.Equal("orders", d.ExecutionConfig.TaskQueue.Name);
        Assert.Equal(TimeSpan.FromHours(1), d.ExecutionConfig.WorkflowRunTimeout.ToTimeSpan());
        Assert.Equal(T0.AddHours(1), d.WorkflowExtendedInfo.RunExpirationTime.ToDateTimeOffset());
        Assert.Null(d.PendingWorkflowTask);

        Assert.Equal(2, d.PendingActivities.Count);
        var started = d.PendingActivities[0];
        Assert.Equal("a", started.ActivityId);
        Assert.Equal(PendingActivityState.Started, started.State);
        Assert.Equal("activity-worker", started.LastWorkerIdentity);
        Assert.Equal(4, started.MaximumAttempts);
        Assert.Equal(T0.AddMinutes(5), started.ExpirationTime.ToDateTimeOffset());
        Assert.Equal(PendingActivityState.Scheduled, d.PendingActivities[1].State);
    }

    [Fact]
    public void Cancel_request_and_backoff_are_visible()
    {
        var (m, started) = WithActivities();
        m.FailStep(started, new Temporalio.Api.Failure.V1.Failure { Message = "boom" }, "activity-worker", T0.AddSeconds(2), attempt: 1);
        m.RequestCancel("dur", "client", T0.AddSeconds(2));
        var d = FlowDescription.Of(m);

        Assert.True(d.WorkflowExtendedInfo.CancelRequested);
        var backoff = d.PendingActivities.Single(a => a.ActivityId == "a");
        Assert.Equal(2, backoff.Attempt);
        Assert.Equal("boom", backoff.LastFailure.Message);
        Assert.NotNull(backoff.NextAttemptScheduleTime);
        Assert.Equal(PendingWorkflowTaskState.Scheduled, d.PendingWorkflowTask.State); // iptal isteği turn açtı
        Assert.Contains(d.PendingActivities, a => a.ActivityId == "b");
    }

    [Fact]
    public void Closed_flow_reports_close_time_and_duration_but_no_pending_work()
    {
        var (m, _) = WithActivities();
        m.Terminate("bitti", null, "operator", T0.AddMinutes(2));
        var d = FlowDescription.Of(m);

        Assert.Equal(WorkflowExecutionStatus.Terminated, d.WorkflowExecutionInfo.Status);
        Assert.Equal(TimeSpan.FromMinutes(2), d.WorkflowExecutionInfo.ExecutionDuration.ToTimeSpan());
        Assert.Empty(d.PendingActivities);
        Assert.Null(d.PendingWorkflowTask);
    }

    [Fact]
    public void Nexus_operations_report_their_attempts_cancellation_and_an_open_breaker()
    {
        var m = FlowMachine.Start(new FlowStartRequest(Realm, "order-1", "req-1", "OrderFlow", "orders", null, null, TimeSpan.FromSeconds(10), "client")
        {
            NexusContext = new() { Endpoint = "orders", Service = "Orders", Operation = "process" },
        }, Guid.NewGuid(), Guid.NewGuid(), T0);
        void Turn(params Command[] commands)
        {
            if (m.Info.Turn is null)
            {
                m.Signal("go", null, null, "client", Guid.NewGuid().ToString(), T0);
            }
            m.RecordTurnStarted(m.Info.Turn!.ScheduledEventId, "p" + m.NextEventId, "worker", T0);
            Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(m.Info.Turn.StartedEventId, new TurnCompletion(commands, "worker")
            {
                NexusEndpoints = new Dictionary<string, Guid> { ["payments"] = Realm.Value },
            }, T0));
        }
        Turn(new Command { CommandType = CommandType.ScheduleNexusOperation, ScheduleNexusOperationCommandAttributes = new() { Endpoint = "payments", Service = "Payments", Operation = "charge" } });
        long id = m.NexusOperations.Keys.Single();
        string requestId = m.NexusOperations[id].RequestId;
        OutboundRecord Start(int attempt) => new() { Start = new NexusCall { ScheduledEventId = id, Attempt = attempt } };

        var d = FlowDescription.Of(m, endpoint => endpoint == m.NexusOperations[id].EndpointId);
        Assert.Equal("Orders", d.WorkflowExtendedInfo.PropagatedNexusSerializationContext.Service);
        var pending = d.PendingNexusOperations.Single();
        Assert.Equal((PendingNexusOperationState.Blocked, "The circuit breaker is open.", 0, id), (pending.State, pending.BlockedReason, pending.Attempt, pending.ScheduledEventId));

        var busy = new Temporalio.Api.Failure.V1.Failure { Message = "meşgul" };
        Assert.Equal(FlowOpResult.Ok, m.RecordNexusOutcome(Start(1), requestId, new NexusCallOutcome.Retry(busy, 1), T0));
        pending = FlowDescription.Of(m, _ => true).PendingNexusOperations.Single();
        Assert.Equal((PendingNexusOperationState.BackingOff, 1, "meşgul", T0.AddSeconds(1)),
            (pending.State, pending.Attempt, pending.LastAttemptFailure.Message, pending.NextAttemptScheduleTime.ToDateTimeOffset()));

        Assert.Equal(FlowOpResult.Ok, m.FireAlarm(new AlarmRecord { NexusRetry = new NexusRetry { ScheduledEventId = id, Attempt = 1 } }, T0));
        Assert.Equal(FlowOpResult.Ok, m.RecordNexusOutcome(Start(2), requestId, new NexusCallOutcome.Started("tok", []), T0));
        Turn(new Command { CommandType = CommandType.RequestCancelNexusOperation, RequestCancelNexusOperationCommandAttributes = new() { ScheduledEventId = id } });
        pending = FlowDescription.Of(m, _ => true).PendingNexusOperations.Single();
        Assert.Equal((PendingNexusOperationState.Started, "tok", 2), (pending.State, pending.OperationToken, pending.Attempt));
        Assert.Equal((NexusOperationCancellationState.Blocked, 0), (pending.CancellationInfo.State, pending.CancellationInfo.Attempt));
    }

    [Fact]
    public void Completion_callbacks_stay_visible_after_the_run_closes()
    {
        var callback = new Callback { Nexus = new() { Url = "temporal://system" } };
        var m = FlowMachine.Start(new FlowStartRequest(Realm, "order-1", "req-1", "OrderFlow", "orders", null, null, TimeSpan.FromSeconds(10), "client")
        {
            Callbacks = [callback],
        }, Guid.NewGuid(), Guid.NewGuid(), T0);
        var standby = FlowDescription.Of(m).Callbacks.Single();
        Assert.Equal((CallbackState.Standby, 0, callback), (standby.State, standby.Attempt, standby.Callback));
        Assert.NotNull(standby.Trigger.WorkflowClosed);
        m.Terminate("bitti", null, "operator", T0);
        m.TakeChanges();
        Assert.Equal((CallbackState.Scheduled, 0), (FlowDescription.Of(m).Callbacks.Single().State, FlowDescription.Of(m).Callbacks.Single().Attempt));
        Assert.Equal(FlowOpResult.Ok, m.RecordCallbackOutcome(1, null, T0));
        Assert.Equal((CallbackState.Succeeded, 1), (FlowDescription.Of(m).Callbacks.Single().State, FlowDescription.Of(m).Callbacks.Single().Attempt));
    }
}
