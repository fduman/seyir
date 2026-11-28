using Google.Protobuf.WellKnownTypes;
using Seyir.Core;
using Seyir.Core.Flows;
using Seyir.Features.WorkflowApi;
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
}
