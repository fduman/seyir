extern alias protocol;
using Grpc.Core;
using protocol::Temporalio.Api.Enums.V1;
using protocol::Temporalio.Api.WorkflowService.V1;
using Seyir.Ui.Services;
using Temporalio.Client;
using Temporalio.Worker;
using Temporalio.Workflows;
using ActivityOptions = protocol::Temporalio.Api.Activity.V1.ActivityOptions;
using Duration = Google.Protobuf.WellKnownTypes.Duration;
using OperatorServiceClient = protocol::Temporalio.Api.OperatorService.V1.OperatorService.OperatorServiceClient;
using RetryPolicy = protocol::Temporalio.Api.Common.V1.RetryPolicy;
using TaskQueue = protocol::Temporalio.Api.TaskQueue.V1.TaskQueue;
using WorkflowServiceClient = protocol::Temporalio.Api.WorkflowService.V1.WorkflowService.WorkflowServiceClient;

namespace Seyir.Sdk.Tests;

/// <summary>Arayüzden activity işlemleri: workflow içindeki bekleyen activity ve standalone activity (gerçek sunucuya karşı).</summary>
public sealed class UiActivityOpsTests
{
    private static SeyirApi Api(Grpc.Net.Client.GrpcChannel channel, bool readOnly = false) =>
        new(new WorkflowServiceClient(channel), new OperatorServiceClient(channel), options: new UiOptions(ReadOnly: readOnly));

    private static string Id() => Guid.NewGuid().ToString();

    /// <summary>Worker'ı olmayan activity'yi bekler; sonucunu ya da hatasının mesajını döner.</summary>
    [Workflow]
    public sealed class OneActivityWorkflow
    {
        [WorkflowRun]
        public async Task<string> RunAsync(string activityQueue)
        {
            try
            {
                return await Workflow.ExecuteActivityAsync<string>("Charge", [], new() { ActivityId = "charge", TaskQueue = activityQueue, StartToCloseTimeout = TimeSpan.FromMinutes(1) });
            }
            catch (Temporalio.Exceptions.ActivityFailureException e) when (e.InnerException is Temporalio.Exceptions.ApplicationFailureException inner)
            {
                return $"{inner.ErrorType}: {inner.Message}";
            }
        }
    }

    [Fact]
    public async Task A_pending_activity_is_paused_changed_reset_and_completed_by_hand()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var channel = server.OpenChannel();
        var api = Api(channel);
        string queue = $"ui-act-{Guid.NewGuid():N}";
        using var worker = new TemporalWorker(client, new TemporalWorkerOptions(queue).AddWorkflow<OneActivityWorkflow>());
        await worker.ExecuteAsync(() => Within(async () =>
        {
            var handle = await client.StartWorkflowAsync((OneActivityWorkflow wf) => wf.RunAsync($"{queue}-a"), new WorkflowOptions($"{queue}-wf", queue));
            var target = await TargetAsync(api, handle, t => t is not null);

            await api.PauseActivityAsync(target, " bakım ", Id(), Ct);
            target = await TargetAsync(api, handle, t => t!.Paused);
            await api.ResetActivityAsync(target, resetHeartbeat: true, keepPaused: true, restoreOptions: false, Id(), Ct);
            target = await TargetAsync(api, handle, t => t!.Paused);
            await api.UnpauseActivityAsync(target, Id(), Ct);
            target = await TargetAsync(api, handle, t => !t!.Paused);

            var original = ActivityOptionsDraft.Of(target.Options);
            Assert.Equal(("1m", $"{queue}-a", ""), (original.StartToClose, original.TaskQueue, original.MaximumAttempts));
            var changed = original with { StartToClose = "2m", MaximumAttempts = "3", Heartbeat = "20s" };
            await api.UpdateActivityOptionsAsync(target, changed, Id(), Ct);
            target = await TargetAsync(api, handle, t => t!.Options!.HeartbeatTimeout is not null);
            Assert.Equal(changed, ActivityOptionsDraft.Of(target.Options));
            await api.UpdateActivityOptionsAsync(target, null, Id(), Ct);
            target = await TargetAsync(api, handle, t => t!.Options!.HeartbeatTimeout is null);
            Assert.Equal(original, ActivityOptionsDraft.Of(target.Options));

            // Başlamamış activity başarısız sayılamaz ama tamamlanabilir.
            var notStarted = await Assert.ThrowsAsync<RpcException>(() => api.FailActivityAsync(target, "x", "", retry: false, Ct));
            Assert.Equal("Çalışan deneme yok", ActivityOpText.Explain(notStarted, ActivityOp.Fail).Title);
            await api.CompleteActivityAsync(target, "\"elle\"", Ct);
            Assert.Equal("elle", await handle.GetResultAsync());

            var closed = await Assert.ThrowsAsync<RpcException>(() => api.PauseActivityAsync(target, "", Id(), Ct));
            Assert.Equal(StatusCode.NotFound, closed.StatusCode);
        }), Ct);
    }

    [Fact]
    public async Task A_running_attempt_is_failed_by_hand()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var channel = server.OpenChannel();
        var api = Api(channel);
        string queue = $"ui-act-{Guid.NewGuid():N}";
        using var worker = new TemporalWorker(client, new TemporalWorkerOptions(queue).AddWorkflow<OneActivityWorkflow>());
        await worker.ExecuteAsync(() => Within(async () =>
        {
            var handle = await client.StartWorkflowAsync((OneActivityWorkflow wf) => wf.RunAsync($"{queue}-a"), new WorkflowOptions($"{queue}-wf", queue));
            await new WorkflowServiceClient(channel).PollActivityTaskQueueAsync(new PollActivityTaskQueueRequest
            {
                Namespace = "default", TaskQueue = new TaskQueue { Name = $"{queue}-a" }, Identity = "worker",
            }, cancellationToken: Ct);
            var target = await TargetAsync(api, handle, t => t is { Started: true });
            await api.FailActivityAsync(target, "kart reddedildi", "CardDeclined", retry: false, Ct);
            Assert.Equal("CardDeclined: kart reddedildi", await handle.GetResultAsync());
        }), Ct);
    }

    [Fact]
    public async Task A_standalone_activity_is_started_paused_canceled_terminated_and_deleted()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = server.OpenChannel();
        var api = Api(channel);
        await Within(async () =>
        {
            var draft = new ActivityStartDraft { ActivityId = " a/1 ", Type = "Charge", Input = "[1, \"x\"]", Spread = true };
            draft.Options.TaskQueue = "ui-standalone";
            draft.Options.MaximumAttempts = "4";
            string request = Id();
            var started = await api.StartActivityAsync("default", draft, request, Ct);
            Assert.Equal(started.RunId, (await api.StartActivityAsync("default", draft, request, Ct)).RunId); // aynı istek
            var duplicate = await Assert.ThrowsAsync<RpcException>(() => api.StartActivityAsync("default", draft, Id(), Ct));
            Assert.Equal("Bu ID kullanılıyor", ActivityStartText.Explain(duplicate).Title);

            var described = await api.DescribeActivityAsync("default", "a/1", started.RunId, Ct);
            Assert.Equal(2, described.Input.Payloads_.Count);
            Assert.Equal(4, described.Info.RetryPolicy.MaximumAttempts);

            var target = new ActivityTarget("default", "", started.RunId, "a/1", false, false, null);
            await api.PauseActivityAsync(target, "", Id(), Ct);
            Assert.Equal(ActivityExecutionStatus.Paused, (await api.DescribeActivityAsync("default", "a/1", started.RunId, Ct)).Info.Status);
            await api.UnpauseActivityAsync(target, Id(), Ct);
            await api.UpdateActivityOptionsAsync(target, new ActivityOptionsDraft { Heartbeat = "9s" }, Id(), Ct);
            Assert.Equal(TimeSpan.FromSeconds(9), (await api.DescribeActivityAsync("default", "a/1", started.RunId, Ct)).Info.HeartbeatTimeout.ToTimeSpan());
            await api.CancelActivityAsync(target, "vazgeçildi", Id(), Ct);
            Assert.Equal(ActivityExecutionStatus.Canceled, (await api.DescribeActivityAsync("default", "a/1", started.RunId, Ct)).Info.Status);

            var second = await api.StartActivityAsync("default", draft, Id(), Ct);
            target = target with { RunId = second.RunId };
            await api.CompleteActivityAsync(target, "42", Ct);
            Assert.Equal("42", PayloadText.Of((await api.DescribeActivityAsync("default", "a/1", second.RunId, Ct)).Outcome.Result));

            var third = await api.StartActivityAsync("default", draft, Id(), Ct);
            target = target with { RunId = third.RunId };
            await api.TerminateActivityAsync(target, "", Id(), Ct);
            Assert.Equal(ActivityExecutionStatus.Terminated, (await api.DescribeActivityAsync("default", "a/1", third.RunId, Ct)).Info.Status);
            await api.DeleteActivityAsync(target, Ct);
            await TaskQueueTests.WaitAsync(async () =>
            {
                try
                {
                    await api.DescribeActivityAsync("default", "a/1", third.RunId, Ct);
                    return false;
                }
                catch (RpcException e) when (e.StatusCode == StatusCode.NotFound)
                {
                    return true;
                }
            }, gone => gone);
        });
    }

    [Fact]
    public void Only_changed_options_are_sent_and_bad_values_are_explained()
    {
        var original = ActivityOptionsDraft.Of(new ActivityOptions
        {
            TaskQueue = new TaskQueue { Name = "q" },
            StartToCloseTimeout = Duration.FromTimeSpan(TimeSpan.FromMinutes(1)),
            RetryPolicy = new RetryPolicy { InitialInterval = Duration.FromTimeSpan(TimeSpan.FromSeconds(1)), BackoffCoefficient = 1.5, MaximumAttempts = 5 },
        });
        var (options, mask) = (original with { StartToClose = "", Backoff = "2,5", MaximumAttempts = "" }).Changes(original);
        Assert.Equal(["start_to_close_timeout", "retry_policy.backoff_coefficient", "retry_policy.maximum_attempts"], mask.Paths);
        Assert.Null(options.StartToCloseTimeout);
        Assert.Equal((2.5, 0), (options.RetryPolicy.BackoffCoefficient, options.RetryPolicy.MaximumAttempts));

        foreach (var bad in new[] { original with { TaskQueue = " " }, original with { Backoff = "0.5" }, original with { MaximumAttempts = "-1" }, original with { Heartbeat = "yarım" } })
        {
            Assert.Throws<FormatException>(() => bad.Changes(original));
        }
        Assert.Null(new ActivityOptionsDraft().ToRetryPolicy());
        var draft = new ActivityStartDraft { ActivityId = "a", Type = "T" };
        Assert.Throws<FormatException>(() => draft.ToRequest("default")); // task queue yok
        (draft.Options.TaskQueue, draft.Options.StartToClose) = ("q", "");
        Assert.Throws<FormatException>(() => draft.ToRequest("default")); // süre yok
    }

    [Fact]
    public async Task A_read_only_ui_changes_nothing()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = server.OpenChannel();
        var api = Api(channel, readOnly: true);
        var target = new ActivityTarget("default", "", "", "a", false, false, null);
        foreach (var call in new Func<Task>[]
        {
            () => api.PauseActivityAsync(target, "", "", Ct), () => api.UnpauseActivityAsync(target, "", Ct), () => api.ResetActivityAsync(target, false, false, false, "", Ct),
            () => api.UpdateActivityOptionsAsync(target, null, "", Ct), () => api.CompleteActivityAsync(target, null, Ct), () => api.FailActivityAsync(target, "x", "", false, Ct),
            () => api.CancelActivityAsync(target, "", "", Ct), () => api.TerminateActivityAsync(target, "", "", Ct), () => api.DeleteActivityAsync(target, Ct),
            () => api.StartActivityAsync("default", new ActivityStartDraft(), "", Ct),
        })
        {
            await Assert.ThrowsAsync<InvalidOperationException>(call);
        }
    }

    /// <summary>Sayfanın kurduğu hedef: bekleyen activity koşula uyana kadar.</summary>
    private static async Task<ActivityTarget> TargetAsync(SeyirApi api, WorkflowHandle handle, Func<ActivityTarget?, bool> until) =>
        (await TaskQueueTests.WaitAsync(async () =>
        {
            var d = await api.DescribeAsync("default", handle.Id, "", Ct);
            return d.PendingActivities.FirstOrDefault() is not { } a ? null
                : new ActivityTarget("default", handle.Id, d.WorkflowExecutionInfo.Execution.RunId, a.ActivityId, a.Paused, a.LastStartedTime is not null, a.ActivityOptions);
        }, t => t is not null && until(t)))!;
}
