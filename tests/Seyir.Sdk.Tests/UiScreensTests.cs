extern alias protocol;
using protocol::Temporalio.Api.Enums.V1;
using protocol::Temporalio.Api.Schedule.V1;
using protocol::Temporalio.Api.Workflow.V1;
using protocol::Temporalio.Api.WorkflowService.V1;
using Seyir.Ui.Services;
using Temporalio.Client;
using Duration = Google.Protobuf.WellKnownTypes.Duration;
using OperatorServiceClient = protocol::Temporalio.Api.OperatorService.V1.OperatorService.OperatorServiceClient;
using TaskQueue = protocol::Temporalio.Api.TaskQueue.V1.TaskQueue;
using WorkflowServiceClient = protocol::Temporalio.Api.WorkflowService.V1.WorkflowService.WorkflowServiceClient;
using WorkflowType = protocol::Temporalio.Api.Common.V1.WorkflowType;

namespace Seyir.Sdk.Tests;

/// <summary>Arayüzün schedule, task queue ve worker ekranlarının sunucu çağrıları gerçek bir Seyir sunucusuna karşı.</summary>
public sealed class UiScreensTests
{
    [Fact]
    public async Task The_ui_lists_and_describes_schedules_and_task_queues()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = server.OpenChannel();
        var service = new WorkflowServiceClient(channel);
        var api = new SeyirApi(service, new OperatorServiceClient(channel));
        var client = await TemporalClient.ConnectAsync(new TemporalClientConnectOptions($"localhost:{server.Port}"));
        string id = $"ui-sched-{Guid.NewGuid():N}";
        string queue = $"ui-tq-{Guid.NewGuid():N}";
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
                            WorkflowId = "wf-" + id, WorkflowType = new WorkflowType { Name = "Never" }, TaskQueue = new TaskQueue { Name = queue },
                        },
                    },
                    State = new ScheduleState { Paused = true, Notes = "deneme" },
                },
            }, cancellationToken: Ct);

            var described = await api.DescribeScheduleAsync("default", id, Ct);
            Assert.Equal(("her 1 sa", true, "deneme"), (ScheduleText.Spec(described.Schedule.Spec), described.Schedule.State.Paused, described.Schedule.State.Notes));
            ListSchedulesResponse listed;
            do
            {
                listed = await api.ListSchedulesAsync("default", null, 100, null, Ct);
            }
            while (listed.Schedules.All(s => s.ScheduleId != id) && await Pause());
            Assert.True(listed.Schedules.Single(s => s.ScheduleId == id).Info.Paused);

            // Worker yokken başlatılan workflow'un görevi task queue'da bekler; poller yoktur.
            await client.StartWorkflowAsync("UiQueued", [], new WorkflowOptions($"ui-q-{Guid.NewGuid():N}", queue));
            TaskQueueKindView workflowTasks;
            do
            {
                workflowTasks = await api.DescribeTaskQueueAsync("default", queue, TaskQueueType.Workflow, Ct);
            }
            while (workflowTasks.Stats.ApproximateBacklogCount < 1 && await Pause());
            Assert.Empty(workflowTasks.Pollers);
            Assert.Equal(0, (await api.DescribeTaskQueueAsync("default", queue, TaskQueueType.Activity, Ct)).Stats.ApproximateBacklogCount);
            Assert.Empty(await api.ListWorkersAsync("default", $"TaskQueue = {WorkflowFilter.Quote(queue)}", Ct));
            Assert.Empty((await api.ListActivitiesAsync("default", "ActivityId = 'yok'", 10, null, Ct)).Executions);
        });
    }

    private static async Task<bool> Pause()
    {
        await Task.Delay(100, Ct);
        return true;
    }
}
