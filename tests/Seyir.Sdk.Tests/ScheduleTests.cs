extern alias protocol;
using Grpc.Core;
using protocol::Temporalio.Api.Enums.V1;
using protocol::Temporalio.Api.Schedule.V1;
using protocol::Temporalio.Api.Workflow.V1;
using protocol::Temporalio.Api.WorkflowService.V1;
using Duration = Google.Protobuf.WellKnownTypes.Duration;
using TaskQueue = protocol::Temporalio.Api.TaskQueue.V1.TaskQueue;
using WorkflowServiceClient = protocol::Temporalio.Api.WorkflowService.V1.WorkflowService.WorkflowServiceClient;
using WorkflowType = protocol::Temporalio.Api.Common.V1.WorkflowType;

namespace Seyir.Sdk.Tests;

/// <summary>Schedule'ın uçtan uca davranışı: zamanlanmış başlatma, TerminateOther, kapanışın schedule'a bildirilmesi, silme.</summary>
public sealed class ScheduleTests
{
    [Fact]
    public async Task Terminate_other_replaces_the_running_workflow_and_the_close_reaches_the_schedule()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = server.OpenChannel();
        var service = new WorkflowServiceClient(channel);
        string id = $"sched-{Guid.NewGuid():N}";
        await Within(async () =>
        {
            // Worker yok: başlatılan workflow çalışır durumda kalır, sonraki an onu sonlandırır.
            await service.CreateScheduleAsync(new CreateScheduleRequest
            {
                Namespace = "default",
                ScheduleId = id,
                RequestId = Guid.NewGuid().ToString(),
                Schedule = new Schedule
                {
                    Spec = new ScheduleSpec { Interval = { new IntervalSpec { Interval = Duration.FromTimeSpan(TimeSpan.FromSeconds(1)) } } },
                    Action = new ScheduleAction
                    {
                        StartWorkflow = new NewWorkflowExecutionInfo
                        {
                            WorkflowId = "wf-" + id,
                            WorkflowType = new WorkflowType { Name = "Never" },
                            TaskQueue = new TaskQueue { Name = "q-" + id },
                        },
                    },
                    Policies = new SchedulePolicies { OverlapPolicy = ScheduleOverlapPolicy.TerminateOther },
                },
            }, cancellationToken: Ct);

            DescribeScheduleResponse described;
            do
            {
                await Task.Delay(200, Ct);
                described = await service.DescribeScheduleAsync(new DescribeScheduleRequest { Namespace = "default", ScheduleId = id }, cancellationToken: Ct);
            }
            while (!described.Info.RecentActions.Any(a => a.StartWorkflowStatus == WorkflowExecutionStatus.Terminated));

            Assert.True(described.Info.ActionCount >= 2);
            Assert.True(described.Info.RunningWorkflows.Count <= 1);
            var terminated = described.Info.RecentActions.First(a => a.StartWorkflowStatus == WorkflowExecutionStatus.Terminated);
            var history = await service.GetWorkflowExecutionHistoryAsync(new GetWorkflowExecutionHistoryRequest
            {
                Namespace = "default", Execution = terminated.StartWorkflowResult,
            }, cancellationToken: Ct);
            var close = history.History.Events.Last();
            Assert.Equal(EventType.WorkflowExecutionTerminated, close.EventType);
            Assert.Equal("terminated by schedule overlap policy", close.WorkflowExecutionTerminatedEventAttributes.Reason);

            // Silme: schedule bulunamaz, başlattığı workflow'lar çalışmaya devam eder.
            await service.DeleteScheduleAsync(new DeleteScheduleRequest { Namespace = "default", ScheduleId = id }, cancellationToken: Ct);
            var gone = await Assert.ThrowsAsync<RpcException>(async () =>
                await service.DescribeScheduleAsync(new DescribeScheduleRequest { Namespace = "default", ScheduleId = id }, cancellationToken: Ct));
            Assert.Equal(StatusCode.NotFound, gone.StatusCode);
        });
    }
    
    [Fact]
    public async Task Cancel_other_requests_cancel_with_the_scheduler_identity()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = server.OpenChannel();
        var service = new WorkflowServiceClient(channel);
        string id = $"sched-{Guid.NewGuid():N}";
        await Within(async () =>
        {
            await service.CreateScheduleAsync(new CreateScheduleRequest
            {
                Namespace = "default",
                ScheduleId = id,
                RequestId = Guid.NewGuid().ToString(),
                Schedule = new Schedule
                {
                    Spec = new ScheduleSpec { Interval = { new IntervalSpec { Interval = Duration.FromTimeSpan(TimeSpan.FromSeconds(1)) } } },
                    Action = new ScheduleAction
                    {
                        StartWorkflow = new NewWorkflowExecutionInfo
                        {
                            WorkflowId = "wf-" + id,
                            WorkflowType = new WorkflowType { Name = "Never" },
                            TaskQueue = new TaskQueue { Name = "q-" + id },
                        },
                    },
                    Policies = new SchedulePolicies { OverlapPolicy = ScheduleOverlapPolicy.CancelOther },
                },
            }, cancellationToken: Ct);

            // Worker yok: iptal isteği ilk workflow'un geçmişine yazılır, workflow kapanmaz (sonraki an bekler).
            protocol::Temporalio.Api.History.V1.HistoryEvent? requested = null;
            while (requested is null)
            {
                await Task.Delay(200, Ct);
                var described = await service.DescribeScheduleAsync(new DescribeScheduleRequest { Namespace = "default", ScheduleId = id }, cancellationToken: Ct);
                if (described.Info.RunningWorkflows.FirstOrDefault() is not { } running)
                {
                    continue;
                }
                var history = await service.GetWorkflowExecutionHistoryAsync(new GetWorkflowExecutionHistoryRequest
                {
                    Namespace = "default", Execution = running,
                }, cancellationToken: Ct);
                requested = history.History.Events.FirstOrDefault(e => e.EventType == EventType.WorkflowExecutionCancelRequested);
            }
            var attributes = requested.WorkflowExecutionCancelRequestedEventAttributes;
            Assert.Equal("cancelled by schedule overlap policy", attributes.Cause);
            Assert.Equal($"temporal-scheduler-default-{id}", attributes.Identity);
            Assert.Null(attributes.ExternalWorkflowExecution);
            Assert.Equal(0, attributes.ExternalInitiatedEventId);
            await service.DeleteScheduleAsync(new DeleteScheduleRequest { Namespace = "default", ScheduleId = id }, cancellationToken: Ct);
        });
    }
}
