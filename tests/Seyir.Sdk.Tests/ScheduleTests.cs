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
            // Yerine geçen çalışma, sonlanan kaydedildikten sonra başlar ve sayılır.
            while (described.Info.ActionCount < 2 || !described.Info.RecentActions.Any(a => a.StartWorkflowStatus == WorkflowExecutionStatus.Terminated));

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
    public async Task Workflow_operations_on_the_internal_flow_of_a_schedule_report_not_found()
    {
        // Schedule'ın iç flow'u workflow değildir: workflow RPC'leri (signal dahil) Internal değil NotFound döner.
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
                    Spec = new ScheduleSpec { Interval = { new IntervalSpec { Interval = Duration.FromTimeSpan(TimeSpan.FromHours(1)) } } },
                    Action = new ScheduleAction
                    {
                        StartWorkflow = new NewWorkflowExecutionInfo
                        {
                            WorkflowId = "wf-" + id,
                            WorkflowType = new WorkflowType { Name = "Never" },
                            TaskQueue = new TaskQueue { Name = "q-" + id },
                        },
                    },
                },
            }, cancellationToken: Ct);

            var execution = new protocol::Temporalio.Api.Common.V1.WorkflowExecution { WorkflowId = Core.Flows.FlowMachine.ScheduleFlowId(id) };
            var calls = new Dictionary<string, Func<Task>>
            {
                ["signal"] = async () => await service.SignalWorkflowExecutionAsync(new SignalWorkflowExecutionRequest
                {
                    Namespace = "default", WorkflowExecution = execution, SignalName = "s", RequestId = Guid.NewGuid().ToString(),
                }, cancellationToken: Ct),
                ["cancel"] = async () => await service.RequestCancelWorkflowExecutionAsync(new RequestCancelWorkflowExecutionRequest
                {
                    Namespace = "default", WorkflowExecution = execution,
                }, cancellationToken: Ct),
                ["terminate"] = async () => await service.TerminateWorkflowExecutionAsync(new TerminateWorkflowExecutionRequest
                {
                    Namespace = "default", WorkflowExecution = execution,
                }, cancellationToken: Ct),
                ["describe"] = async () => await service.DescribeWorkflowExecutionAsync(new DescribeWorkflowExecutionRequest
                {
                    Namespace = "default", Execution = execution,
                }, cancellationToken: Ct),
                ["history"] = async () => await service.GetWorkflowExecutionHistoryAsync(new GetWorkflowExecutionHistoryRequest
                {
                    Namespace = "default", Execution = execution,
                }, cancellationToken: Ct),
            };
            foreach (var (name, call) in calls)
            {
                var error = await Assert.ThrowsAsync<RpcException>(call);
                Assert.True(error.StatusCode == StatusCode.NotFound, $"{name}: {error.StatusCode} {error.Status.Detail}");
            }
            // Reddedilen çağrılar schedule'a dokunmadı.
            var described = await service.DescribeScheduleAsync(new DescribeScheduleRequest { Namespace = "default", ScheduleId = id }, cancellationToken: Ct);
            Assert.False(described.Schedule.State.Paused);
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
