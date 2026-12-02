using System.Net;
using System.Net.Sockets;
using Seyir.Server;
using Temporalio.Activities;
using Temporalio.Client;
using Temporalio.Worker;
using Temporalio.Workflows;

namespace Seyir.Sdk.Tests;

/// <summary>Resmî Temporal .NET SDK'sı ile uçtan uca: start, activity, signal, sonuç.</summary>
public sealed class DotnetSdkTests
{
    [Fact]
    public async Task Workflow_with_an_activity_and_a_signal_completes()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var worker = NewWorker(client);

        string? result = null;
        await worker.ExecuteAsync(() => Within(async () =>
        {
            var handle = await client.StartWorkflowAsync((GreetingWorkflow wf) => wf.RunAsync("Seyir"), Options("greeting"));
            await handle.SignalAsync(wf => wf.GoAsync());
            result = await handle.GetResultAsync().WaitAsync(TimeSpan.FromSeconds(60), Ct);
        }), Ct);

        Assert.Equal("Merhaba Seyir!", result);
    }

    [Fact]
    public async Task Failing_activity_is_retried_until_it_succeeds()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var worker = NewWorker(client);

        string? result = null;
        await worker.ExecuteAsync(() => Within(async () =>
        {
            var handle = await client.StartWorkflowAsync((RetryingWorkflow wf) => wf.RunAsync(), Options("retry"));
            result = await handle.GetResultAsync();
        }), Ct);

        Assert.Equal("attempt 3", result); // iki başarısız deneme journal'a yazılmadan yeniden denendi
    }

    [Fact]
    public async Task Node_service_is_refused_on_the_sdk_port()
    {
        // İç servis yalnızca iç porttan: SDK portuna ulaşan biri workflow geçmişini okuyamaz, backlog'a yazamaz.
        await using var server = await TestServer.StartAsync();
        using var channel = Grpc.Net.Client.GrpcChannel.ForAddress($"http://localhost:{server.Port}");
        var client = new Seyir.Protocol.Node.NodeService.NodeServiceClient(channel);
        var error = await Assert.ThrowsAsync<Grpc.Core.RpcException>(() => client.StartTaskAsync(
            new Seyir.Protocol.Node.StartTaskRequest { Record = new Seyir.Protocol.Persistence.DispatchRecord() }, cancellationToken: Ct).ResponseAsync);
        Assert.Equal(Grpc.Core.StatusCode.PermissionDenied, error.StatusCode);
    }

    [Fact]
    public async Task Durable_timer_fires_and_the_workflow_completes()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var worker = NewWorker(client);

        string? result = null;
        await worker.ExecuteAsync(() => Within(async () =>
        {
            var handle = await client.StartWorkflowAsync((TimerWorkflow wf) => wf.RunAsync(), Options("timer"));
            result = await handle.GetResultAsync().WaitAsync(TimeSpan.FromSeconds(60), Ct);
        }), Ct);

        Assert.Equal("uyandı", result);
    }

    [Fact]
    public async Task Activity_failure_reaches_the_workflow_as_an_activity_failure()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var worker = NewWorker(client);

        string? result = null;
        await worker.ExecuteAsync(() => Within(async () =>
        {
            var handle = await client.StartWorkflowAsync((FailingActivityWorkflow wf) => wf.RunAsync(), Options("activity-failure"));
            result = await handle.GetResultAsync().WaitAsync(TimeSpan.FromSeconds(60), Ct);
        }), Ct);

        Assert.Equal("yakalandı: kart reddedildi", result);
    }

    [Fact]
    public async Task Failed_workflow_surfaces_as_workflow_failed_to_the_client()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var worker = NewWorker(client);

        Exception? error = null;
        await worker.ExecuteAsync(() => Within(async () =>
        {
            var handle = await client.StartWorkflowAsync((FailingWorkflow wf) => wf.RunAsync(), Options("workflow-failure"));
            error = await Record.ExceptionAsync(() => handle.GetResultAsync().WaitAsync(TimeSpan.FromSeconds(60), Ct));
        }), Ct);

        var failed = Assert.IsType<Temporalio.Exceptions.WorkflowFailedException>(error);
        var cause = Assert.IsType<Temporalio.Exceptions.ApplicationFailureException>(failed.InnerException);
        Assert.Equal("sipariş geçersiz", cause.Message);
    }

    [Fact]
    public async Task Workflow_survives_a_server_restart_mid_run()
    {
        string db = TestServer.NewDatabasePath();
        int port = TestServer.FreePort();
        string id = $"restart-{Guid.NewGuid():N}";

        // 1. Sunucu: workflow activity'yi bitirir ve signal beklerken sunucu durur.
        await using (var first = await TestServer.StartAsync(db, port, deleteOnDispose: false))
        {
            var client = await first.ConnectAsync();
            using var worker = NewWorker(client);
            await worker.ExecuteAsync(() => Within(async () =>
            {
                var handle = await client.StartWorkflowAsync((GreetingWorkflow wf) => wf.RunAsync("Seyir"), new WorkflowOptions(id, TaskQueue));
                await WaitForActivityCompletedAsync(handle);
            }), Ct);
        }

        // 2. Sunucu: aynı veritabanı, soğuk başlangıç. Signal gelir, worker baştan replay edip tamamlar.
        await using var second = await TestServer.StartAsync(db, port, deleteOnDispose: true);
        var again = await second.ConnectAsync();
        using var worker2 = NewWorker(again);
        string? result = null;
        await worker2.ExecuteAsync(async () =>
        {
            var handle = again.GetWorkflowHandle<GreetingWorkflow>(id);
            await handle.SignalAsync(wf => wf.GoAsync());
            result = await handle.GetResultAsync<string>().WaitAsync(TimeSpan.FromSeconds(60), Ct);
        }, Ct);

        Assert.Equal("Merhaba Seyir!", result);
    }

    [Fact]
    public async Task Canceled_workflow_surfaces_as_canceled_to_the_client()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var worker = NewWorker(client);

        Exception? error = null;
        await worker.ExecuteAsync(() => Within(async () =>
        {
            var handle = await client.StartWorkflowAsync((WaitingWorkflow wf) => wf.RunAsync(), Options("cancel"));
            await handle.CancelAsync();
            error = await Record.ExceptionAsync(() => handle.GetResultAsync());
            var description = await handle.DescribeAsync();
            Assert.Equal("Canceled", description.Status.ToString()); // tip adı yazılmaz (CS0433)
        }), Ct);

        var failed = Assert.IsType<Temporalio.Exceptions.WorkflowFailedException>(error);
        Assert.IsType<Temporalio.Exceptions.CanceledFailureException>(failed.InnerException);
    }

    [Fact]
    public async Task Terminated_workflow_surfaces_as_terminated_and_is_described()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var worker = NewWorker(client);

        Exception? error = null;
        await worker.ExecuteAsync(() => Within(async () =>
        {
            var handle = await client.StartWorkflowAsync((WaitingWorkflow wf) => wf.RunAsync(), Options("terminate"));
            var running = await handle.DescribeAsync();
            Assert.Equal("Running", running.Status.ToString()); // tip adı yazılmaz (CS0433)
            Assert.Equal("WaitingWorkflow", running.WorkflowType);

            await handle.TerminateAsync("elle durduruldu");
            error = await Record.ExceptionAsync(() => handle.GetResultAsync());
            var closed = await handle.DescribeAsync();
            Assert.Equal("Terminated", closed.Status.ToString()); // tip adı yazılmaz (CS0433)
            Assert.NotNull(closed.CloseTime);
        }), Ct);

        var failed = Assert.IsType<Temporalio.Exceptions.WorkflowFailedException>(error);
        var terminated = Assert.IsType<Temporalio.Exceptions.TerminatedFailureException>(failed.InnerException);
        Assert.Equal("elle durduruldu", terminated.Message);
    }

    [Fact]
    public async Task Continue_as_new_chain_completes_and_the_client_follows_it()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var worker = NewWorker(client);

        string? result = null;
        string? firstRunId = null;
        await worker.ExecuteAsync(() => Within(async () =>
        {
            var handle = await client.StartWorkflowAsync((ContinuingWorkflow wf) => wf.RunAsync(1), Options("continue"));
            firstRunId = handle.ResultRunId;
            result = await handle.GetResultAsync(); // istemci ContinuedAsNew'u izleyip son run'ın sonucunu bekler
            var latest = await client.GetWorkflowHandle(handle.Id).DescribeAsync();
            Assert.NotEqual(firstRunId, latest.RunId);
            Assert.Equal("Completed", latest.Status.ToString()); // tip adı yazılmaz (CS0433)
        }), Ct);

        Assert.Equal("run 3", result);
    }

    [Fact]
    public async Task Start_handle_reaches_the_latest_run_after_continue_as_new()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var worker = NewWorker(client);

        Exception? error = null;
        await worker.ExecuteAsync(() => Within(async () =>
        {
            // Başlatma handle'ı FirstExecutionRunId taşır; zincir ilerlese de sonlandırma son run'a ulaşmalı.
            var handle = await client.StartWorkflowAsync((ContinueThenWaitWorkflow wf) => wf.RunAsync(1), Options("continue-terminate"));
            var deadline = DateTime.UtcNow.AddSeconds(30);
            while ((await client.GetWorkflowHandle(handle.Id).DescribeAsync()).RunId == handle.ResultRunId && DateTime.UtcNow < deadline)
            {
                await Task.Delay(100, Ct);
            }
            await handle.TerminateAsync("yeter");
            error = await Record.ExceptionAsync(() => handle.GetResultAsync());
        }), Ct);

        var failed = Assert.IsType<Temporalio.Exceptions.WorkflowFailedException>(error);
        Assert.IsType<Temporalio.Exceptions.TerminatedFailureException>(failed.InnerException);
    }

    [Fact]
    public async Task Start_delay_postpones_the_workflow_and_memo_is_described()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var worker = NewWorker(client);

        await worker.ExecuteAsync(() => Within(async () =>
        {
            var options = Options("delay");
            options.StartDelay = TimeSpan.FromSeconds(1);
            options.Memo = new Dictionary<string, object> { ["owner"] = "furkan" };
            var started = DateTime.UtcNow;
            var handle = await client.StartWorkflowAsync((TimerWorkflow wf) => wf.RunAsync(), options);
            Assert.Equal("uyandı", await handle.GetResultAsync());
            Assert.True(DateTime.UtcNow - started >= TimeSpan.FromSeconds(2)); // 1 sn gecikme + 1 sn timer

            var description = await handle.DescribeAsync();
            Assert.Equal("furkan", await description.Memo["owner"].ToValueAsync<string>());
            Assert.True(description.ExecutionTime > description.StartTime);
        }), Ct);
    }

    [Fact]
    public async Task Failed_workflow_is_retried_by_its_retry_policy()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var worker = NewWorker(client);

        string? result = null;
        await worker.ExecuteAsync(() => Within(async () =>
        {
            var options = Options("workflow-retry");
            options.RetryPolicy = new Temporalio.Common.RetryPolicy { InitialInterval = TimeSpan.FromMilliseconds(200), MaximumAttempts = 3 };
            var handle = await client.StartWorkflowAsync((FlakyWorkflow wf) => wf.RunAsync(), options);
            result = await handle.GetResultAsync(); // istemci retry run'ını izler
        }), Ct);

        Assert.Equal("attempt 2", result);
    }

    [Fact]
    public async Task Cron_workflow_runs_again_on_schedule()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var worker = NewWorker(client);

        await worker.ExecuteAsync(() => Within(async () =>
        {
            var options = Options("cron");
            options.CronSchedule = "@every 1s";
            var handle = await client.StartWorkflowAsync((TimerlessWorkflow wf) => wf.RunAsync(), options);
            var latest = client.GetWorkflowHandle(handle.Id);
            var deadline = DateTime.UtcNow.AddSeconds(30);
            int runs = 0;
            string? lastRun = null;
            while (runs < 3 && DateTime.UtcNow < deadline)
            {
                var d = await latest.DescribeAsync();
                if (d.RunId != lastRun)
                {
                    runs++;
                    lastRun = d.RunId;
                }
                await Task.Delay(200, Ct);
            }
            Assert.True(runs >= 3, $"cron produced {runs} runs");
            await latest.TerminateAsync("yeter");
        }), Ct);
    }

    [Fact]
    public async Task Signal_with_start_delivers_the_signal_to_a_new_run()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var worker = NewWorker(client);

        string? result = null;
        await worker.ExecuteAsync(() => Within(async () =>
        {
            var options = Options("signal-with-start");
            options.SignalWithStart((GreetingWorkflow wf) => wf.GoAsync());
            var handle = await client.StartWorkflowAsync((GreetingWorkflow wf) => wf.RunAsync("Seyir"), options);
            result = await handle.GetResultAsync();
        }), Ct);

        Assert.Equal("Merhaba Seyir!", result);
    }

    [Fact]
    public async Task Workflow_signals_and_cancels_other_workflows()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var worker = NewWorker(client);

        string? greeting = null, sent = null, missing = null;
        await worker.ExecuteAsync(() => Within(async () =>
        {
            var receiver = await client.StartWorkflowAsync((GreetingWorkflow wf) => wf.RunAsync("Seyir"), Options("receiver"));
            sent = await client.ExecuteWorkflowAsync((SignalerWorkflow wf) => wf.RunAsync(receiver.Id), Options("signaler"));
            greeting = await receiver.GetResultAsync();
            missing = await client.ExecuteWorkflowAsync((SignalerWorkflow wf) => wf.RunAsync("no-such-workflow"), Options("signaler"));

            var waiting = await client.StartWorkflowAsync((WaitingWorkflow wf) => wf.RunAsync(), Options("waiting"));
            Assert.Equal("canceled", await client.ExecuteWorkflowAsync((CancelerWorkflow wf) => wf.RunAsync(waiting.Id), Options("canceler")));
            var failure = await Assert.ThrowsAsync<Temporalio.Exceptions.WorkflowFailedException>(() => waiting.GetResultAsync());
            Assert.IsType<Temporalio.Exceptions.CanceledFailureException>(failure.InnerException);
        }), Ct);

        Assert.Equal("sent", sent);
        Assert.Equal("Merhaba Seyir!", greeting);
        Assert.Equal("failed", missing); // hedef yok: SignalExternalWorkflowExecutionFailed workflow'a hata olarak döner
    }

    [Fact]
    public async Task Child_workflows_return_results_failures_and_follow_the_parent_close_policy()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var worker = NewWorker(client);

        string? result = null;
        await worker.ExecuteAsync(() => Within(async () =>
        {
            result = await client.ExecuteWorkflowAsync((ParentWorkflow wf) => wf.RunAsync(), Options("parent"));

            // Ebeveyn bitince bekleyen child varsayılan politikayla (Terminate) sonlandırılır.
            string childId = $"orphan-{Guid.NewGuid():N}";
            await client.ExecuteWorkflowAsync((AbandoningParentWorkflow wf) => wf.RunAsync(childId), Options("abandoning"));
            var orphan = client.GetWorkflowHandle(childId);
            var failure = await Assert.ThrowsAsync<Temporalio.Exceptions.WorkflowFailedException>(() => orphan.GetResultAsync<string>());
            Assert.IsType<Temporalio.Exceptions.TerminatedFailureException>(failure.InnerException);
        }), Ct);

        Assert.Equal("tamam | failed: sipariş geçersiz | duplicate", result);
    }

    [Fact]
    public async Task Queries_read_the_workflow_state_while_it_runs_and_after_it_closes()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var worker = NewWorker(client);

        await worker.ExecuteAsync(() => Within(async () =>
        {
            var handle = await client.StartWorkflowAsync((QueryableWorkflow wf) => wf.RunAsync(), Options("query"));
            Assert.Equal("bekliyor", await handle.QueryAsync(wf => wf.State)); // ilk turn'ü bekler ya da doğrudan gider
            Assert.Equal("bekliyor", await handle.QueryAsync(wf => wf.State)); // bekleyen turn yok: doğrudan runner'a
            var failed = await Assert.ThrowsAsync<Temporalio.Exceptions.WorkflowQueryFailedException>(() => handle.QueryAsync(wf => wf.Fail()));
            Assert.Contains("sorgu hatası", failed.Message, StringComparison.Ordinal);

            // Signal'ın açtığı turn sürerken gelen query o turn'ün (ya da kapanmış run'ın) durumunu görür.
            await handle.SignalAsync(wf => wf.FinishAsync());
            Assert.Equal("bitti", await handle.QueryAsync(wf => wf.State));
            Assert.Equal("bitti", await handle.GetResultAsync());

            Assert.Equal("bitti", await handle.QueryAsync(wf => wf.State)); // kapanmış run: history'den replay
            var rejected = await Assert.ThrowsAsync<Temporalio.Exceptions.WorkflowQueryRejectedException>(
                () => handle.QueryAsync(wf => wf.State, RejectIfNotOpen()));
            Assert.Equal("Completed", rejected.WorkflowStatus.ToString());
        }), Ct);
    }

    [Fact]
    public async Task Updates_change_the_workflow_and_return_results_rejections_and_late_outcomes()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var worker = NewWorker(client);

        string? result = null;
        await worker.ExecuteAsync(() => Within(async () =>
        {
            var handle = await client.StartWorkflowAsync((UpdatableWorkflow wf) => wf.RunAsync(), Options("update"));
            Assert.Equal("?", await handle.ExecuteUpdateAsync(wf => wf.SetNameAsync("Seyir")));

            // Doğrulayıcı reddi: geçmişe bir şey yazılmaz, istemci hata olarak görür.
            var rejected = await Assert.ThrowsAsync<Temporalio.Exceptions.WorkflowUpdateFailedException>(() => handle.ExecuteUpdateAsync(wf => wf.SetNameAsync("")));
            Assert.Contains("ad boş", rejected.InnerException!.Message, StringComparison.Ordinal);

            // Kabulde dönen update'in sonucu sonra sorulur (PollWorkflowExecutionUpdate).
            var slow = await handle.StartUpdateAsync(wf => wf.SlowAsync(), new WorkflowUpdateStartOptions { WaitForStage = WorkflowUpdateStage.Accepted });
            Assert.Equal("yavaş", await slow.GetResultAsync());

            // Aynı kimlikli update ikinci kez çalışmaz: ilk sonucu döner.
            var fixedId = new WorkflowUpdateOptions { Id = $"rename-{Guid.NewGuid():N}" };
            Assert.Equal("Seyir", await handle.ExecuteUpdateAsync(wf => wf.SetNameAsync("Temporal"), fixedId));
            Assert.Equal("Seyir", await handle.ExecuteUpdateAsync(wf => wf.SetNameAsync("başka"), fixedId));

            await handle.ExecuteUpdateAsync(wf => wf.FinishAsync());
            result = await handle.GetResultAsync();
        }), Ct);

        Assert.Equal("Temporal", result);
    }

    [Fact]
    public async Task Sticky_worker_keeps_the_run_cached_and_a_new_worker_takes_over_after_it_stops()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        WorkflowHandle<QueryableWorkflow, string>? handle = null;

        using (var first = NewWorker(client))
        {
            await first.ExecuteAsync(() => Within(async () =>
            {
                handle = await client.StartWorkflowAsync((QueryableWorkflow wf) => wf.RunAsync(), Options("sticky"));
                Assert.Equal("bekliyor", await handle.QueryAsync(wf => wf.State));
                Assert.Equal("bekliyor", await handle.ExecuteUpdateAsync(wf => wf.RenameAsync("ilk"))); // sticky turn
                Assert.Equal("ilk", await handle.QueryAsync(wf => wf.State)); // sticky query: önbellekten
            }), Ct);
        }

        // İlk worker kapandı (sticky kuyruğu da): sonraki işler normal kuyruktan yeni worker'a, tam replay ile.
        using var second = NewWorker(client);
        string? result = null;
        await second.ExecuteAsync(() => Within(async () =>
        {
            Assert.Equal("ilk", await handle!.QueryAsync(wf => wf.State));
            await handle.SignalAsync(wf => wf.FinishAsync());
            result = await handle.GetResultAsync();
        }), Ct);

        Assert.Equal("bitti", result);
        var history = await handle!.FetchHistoryAsync();
        Assert.Contains(history.Events, e => e.WorkflowTaskScheduledEventAttributes?.TaskQueue?.Kind.ToString() == "Sticky");
    }

    [Fact]
    public async Task Local_activities_are_retried_in_the_worker_and_recorded_as_markers()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var worker = NewWorker(client);

        string? result = null;
        WorkflowHandle<LocalActivityWorkflow, string>? handle = null;
        await worker.ExecuteAsync(() => Within(async () =>
        {
            handle = await client.StartWorkflowAsync((LocalActivityWorkflow wf) => wf.RunAsync(false), Options("local"));
            result = await handle.GetResultAsync();
        }), Ct);

        Assert.Equal("Merhaba yerel: attempt 3", result);
        var history = await handle!.FetchHistoryAsync();
        var markers = history.Events.Where(e => e.MarkerRecordedEventAttributes is not null).ToList();
        Assert.Equal(2, markers.Count); // denemeler worker'da kaldı
        Assert.All(markers, e => Assert.Equal("core_local_activity", e.MarkerRecordedEventAttributes.MarkerName));
        Assert.DoesNotContain(history.Events, e => e.ActivityTaskScheduledEventAttributes is not null);
    }

    [Fact]
    public async Task Local_activity_longer_than_the_workflow_task_timeout_heartbeats_the_task()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var worker = NewWorker(client);

        string? result = null;
        WorkflowHandle<LocalActivityWorkflow, string>? handle = null;
        await worker.ExecuteAsync(() => Within(async () =>
        {
            var options = Options("local-slow");
            options.TaskTimeout = TimeSpan.FromSeconds(5); // local activity 7 sn sürer: SDK turn'ü ~4 sn'de ForceCreateNewWorkflowTask ile uzatır
            handle = await client.StartWorkflowAsync((LocalActivityWorkflow wf) => wf.RunAsync(true), options);
            result = await handle.GetResultAsync();
        }), Ct);

        Assert.Equal("Merhaba yerel: attempt 3", result);
        var history = await handle!.FetchHistoryAsync();
        Assert.Equal(3, history.Events.Count(e => e.MarkerRecordedEventAttributes is not null));
        Assert.DoesNotContain(history.Events, e => e.WorkflowTaskTimedOutEventAttributes is not null);
        // Uzatma: Completed'ı (o ana kadarki marker'lardan sonra) tetikleyen bir olay olmadan Scheduled izler; bütün turn'ler ilk denemede.
        var events = history.Events.ToList();
        bool extended = false;
        for (int i = 0; i < events.Count && !extended; i++)
        {
            if (events[i].WorkflowTaskCompletedEventAttributes is null)
            {
                continue;
            }
            int j = i + 1;
            while (j < events.Count && events[j].MarkerRecordedEventAttributes is not null)
            {
                j++;
            }
            extended = j < events.Count && events[j].WorkflowTaskScheduledEventAttributes is not null;
        }
        Assert.True(extended, "no workflow task heartbeat in history");
        // Uzatılan turn cevapta döndü: aynı worker'da, eşleşmeye gitmeden başladı (Temporal: return_new_workflow_task).
        Assert.Contains(events, e => e.WorkflowTaskStartedEventAttributes?.RequestId == "request-from-RespondWorkflowTaskCompleted");
        Assert.All(events.Where(e => e.WorkflowTaskScheduledEventAttributes is not null), e => Assert.Equal(1, e.WorkflowTaskScheduledEventAttributes.Attempt));
    }

    [Fact]
    public async Task Activity_is_completed_asynchronously_by_id()
    {
        // Async activity handle'ı workflow/run/activity kimliğiyle (Temporal: ...ById RPC'leri).
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var worker = NewWorker(client);

        string? result = null;
        await worker.ExecuteAsync(() => Within(async () =>
        {
            var options = Options("deferred");
            var started = GreetingActivities.DeferredStarted.GetOrAdd(options.Id!, _ => new());
            var handle = await client.StartWorkflowAsync((DeferredWorkflow wf) => wf.RunAsync(), options);
            var info = await started.Task.WaitAsync(Ct);
            var activity = client.GetAsyncActivityHandle(info.WorkflowId!, info.WorkflowRunId!, info.ActivityId);
            await activity.HeartbeatAsync(new() { Details = ["yarısı"] });
            await activity.CompleteAsync("dışarıdan");
            result = await handle.GetResultAsync();

            // Tamamlanmış activity artık bulunamaz.
            var again = await Assert.ThrowsAsync<Temporalio.Exceptions.RpcException>(() => activity.CompleteAsync("ikinci"));
            Assert.Equal(Temporalio.Exceptions.RpcException.StatusCode.NotFound, again.Code);
        }), Ct);

        Assert.Equal("dışarıdan", result);
    }

    [Fact]
    public async Task Patched_workflow_upserts_memo_and_search_attributes()
    {
        // Workflow.Patched marker'la birlikte TemporalChangeVersion search attribute'unu upsert eder; özel attribute kayıtlı olmalı.
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        await Operator.CallAsync(client, "AddSearchAttributes",
            """{"namespace":"default","searchAttributes":{"SeyirTestKeyword":"INDEXED_VALUE_TYPE_KEYWORD"}}""");
        using var worker = NewWorker(client);

        string? result = null;
        WorkflowExecutionDescription? description = null;
        await worker.ExecuteAsync(() => Within(async () =>
        {
            var handle = await client.StartWorkflowAsync((PatchingWorkflow wf) => wf.RunAsync(), Options("patched"));
            result = await handle.GetResultAsync();
            description = await handle.DescribeAsync();
        }), Ct);

        Assert.Equal("yeni", result);
        Assert.NotNull(description);
        Assert.Equal("ikinci", await description.Memo["durum"].ToValueAsync<string>());
        Assert.False(description.Memo.ContainsKey("silinecek"));
        Assert.Equal("seyir", description.TypedSearchAttributes.Get(PatchingWorkflow.Key));
    }

    [Fact]
    public async Task Update_during_a_long_local_activity_is_handled_on_the_extended_task()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var worker = NewWorker(client);

        string? pong = null;
        string? result = null;
        await worker.ExecuteAsync(() => Within(async () =>
        {
            var options = Options("local-update");
            options.TaskTimeout = TimeSpan.FromSeconds(5);
            var handle = await client.StartWorkflowAsync((LocalActivityWorkflow wf) => wf.RunAsync(true), options);
            await Task.Delay(TimeSpan.FromSeconds(2), Ct); // local activity sürüyor, turn worker'da
            pong = await handle.ExecuteUpdateAsync(wf => wf.PingAsync());
            result = await handle.GetResultAsync();
        }), Ct);

        Assert.Equal(("pong", "Merhaba yerel: attempt 3"), (pong, result));
    }

    [Fact]
    public async Task Failed_activity_attempt_passes_its_last_heartbeat_to_the_retry()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var worker = NewWorker(client);

        string? result = null;
        await worker.ExecuteAsync(() => Within(async () =>
        {
            var handle = await client.StartWorkflowAsync((ResumingWorkflow wf) => wf.RunAsync(), Options("resume"));
            result = await handle.GetResultAsync();
        }), Ct);

        Assert.Equal("kaldığı yerden: adım-1", result);
    }

    /// <summary>QueryRejectCondition.NotOpen (tip adı yazılmaz: Temporalio.Api.* iki derlemede de var, CS0433).</summary>
    private static WorkflowQueryOptions RejectIfNotOpen()
    {
        var options = new WorkflowQueryOptions();
        var property = typeof(WorkflowQueryOptions).GetProperty(nameof(WorkflowQueryOptions.RejectCondition))!;
        var type = Nullable.GetUnderlyingType(property.PropertyType) ?? property.PropertyType;
        property.SetValue(options, Enum.Parse(type, "NotOpen"));
        return options;
    }

    private const string TaskQueue = "sdk-sample";

    private static WorkflowOptions Options(string prefix) => new($"{prefix}-{Guid.NewGuid():N}", TaskQueue);

    private static TemporalWorker NewWorker(TemporalClient client) => new(client, new TemporalWorkerOptions(TaskQueue)
        .AddWorkflow<GreetingWorkflow>()
        .AddWorkflow<PatchingWorkflow>()
        .AddWorkflow<TimerWorkflow>()
        .AddWorkflow<FailingActivityWorkflow>()
        .AddWorkflow<FailingWorkflow>()
        .AddWorkflow<RetryingWorkflow>()
        .AddWorkflow<WaitingWorkflow>()
        .AddWorkflow<ContinuingWorkflow>()
        .AddWorkflow<ContinueThenWaitWorkflow>()
        .AddWorkflow<FlakyWorkflow>()
        .AddWorkflow<TimerlessWorkflow>()
        .AddWorkflow<SignalerWorkflow>()
        .AddWorkflow<CancelerWorkflow>()
        .AddWorkflow<ParentWorkflow>()
        .AddWorkflow<AbandoningParentWorkflow>()
        .AddWorkflow<QueryableWorkflow>()
        .AddWorkflow<UpdatableWorkflow>()
        .AddWorkflow<LocalActivityWorkflow>()
        .AddWorkflow<ResumingWorkflow>()
        .AddWorkflow<DeferredWorkflow>()
        .AddActivity(GreetingActivities.ResumeAsync)
        .AddActivity(GreetingActivities.Deferred)
        .AddActivity(GreetingActivities.SlowAsync)
        .AddActivity(GreetingActivities.Flaky)
        .AddActivity(GreetingActivities.Greet)
        .AddActivity(GreetingActivities.Charge));

    private static async Task WaitForActivityCompletedAsync(WorkflowHandle handle)
    {
        var deadline = DateTime.UtcNow.AddSeconds(60);
        while (DateTime.UtcNow < deadline)
        {
            await foreach (var e in handle.FetchHistoryEventsAsync())
            {
                // Tip adı yazılmaz: Temporalio.Api.* hem SDK'da hem Seyir.Protocol'de var (CS0433).
                if (e.ActivityTaskCompletedEventAttributes is not null)
                {
                    return;
                }
            }
            await Task.Delay(100, Ct);
        }
        Assert.Fail("activity did not complete in time");
    }
}

/// <summary>Testin kendi Seyir sunucusu: boş port, geçici SQLite dosyası.</summary>
public sealed class TestServer : IAsyncDisposable
{
    private readonly Microsoft.AspNetCore.Builder.WebApplication _app;
    private readonly string _db;
    private readonly bool _deleteOnDispose;
    private int _disposed;

    private TestServer(Microsoft.AspNetCore.Builder.WebApplication app, string db, int port, bool deleteOnDispose)
    {
        _app = app;
        _db = db;
        Port = port;
        _deleteOnDispose = deleteOnDispose;
    }

    public int Port { get; }

    public IServiceProvider Services => _app.Services;

    public static Task<TestServer> StartAsync() => StartAsync(NewDatabasePath(), FreePort(), deleteOnDispose: true);

    public static Task<TestServer> StartAsync(string db, int port, bool deleteOnDispose, params string[] extra) =>
        StartAsync(db, port, deleteOnDispose, schemaSteps: null, extra);

    public static async Task<TestServer> StartAsync(string db, int port, bool deleteOnDispose,
        IReadOnlyList<Seyir.Persistence.ISchemaStep>? schemaSteps, params string[] extra)
    {
        var app = await SeyirHost.BuildAsync([$"--Seyir:Port={port}", $"--Seyir:InternalPort={FreePort()}", "--Seyir:Bind=loopback",
            $"--Seyir:Sqlite:ConnectionString=Data Source={db}", .. extra], schemaSteps);
        await app.StartAsync(Ct);
        return new TestServer(app, db, port, deleteOnDispose);
    }

    /// <summary>
    /// Ham gRPC kanalı; düğüm cell'lerini henüz almamışken dönen Unavailable yeniden denenir (SDK istemcisi gibi).
    /// </summary>
    public Grpc.Net.Client.GrpcChannel OpenChannel() => Grpc.Net.Client.GrpcChannel.ForAddress($"http://localhost:{Port}", new Grpc.Net.Client.GrpcChannelOptions
    {
        ServiceConfig = new Grpc.Net.Client.Configuration.ServiceConfig
        {
            MethodConfigs =
            {
                new Grpc.Net.Client.Configuration.MethodConfig
                {
                    Names = { Grpc.Net.Client.Configuration.MethodName.Default },
                    RetryPolicy = new Grpc.Net.Client.Configuration.RetryPolicy
                    {
                        MaxAttempts = 5,
                        InitialBackoff = TimeSpan.FromMilliseconds(200),
                        MaxBackoff = TimeSpan.FromSeconds(2),
                        BackoffMultiplier = 2,
                        RetryableStatusCodes = { Grpc.Core.StatusCode.Unavailable },
                    },
                },
            },
        },
    });

    public Task<TemporalClient> ConnectAsync() => TemporalClient.ConnectAsync(new TemporalClientConnectOptions($"localhost:{Port}"));

    public static string NewDatabasePath() => Path.Combine(Path.GetTempPath(), $"seyir-sdk-{Guid.NewGuid():N}.db");

    public static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    /// <summary>Birden çok kez çağrılabilir (test ortasında kapatılan düğüm, sonra <c>await using</c>).</summary>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 1)
        {
            return;
        }
        try
        {
            await _app.StopAsync(CancellationToken.None);
        }
        catch (Seyir.Persistence.SchemaIncompatibleException)
        {
            // Düğüm bilmediği bir şema biçimini görüp kendini kapattı (ClusterFormatTests): beklenen; düğüm servisi
            // kapanışta bu hatayı yeniden atabilir (izleyici ile katılım sonrası doğrulama yarışır).
        }
        await _app.DisposeAsync();
        Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools();
        if (_deleteOnDispose)
        {
            foreach (var suffix in new[] { "", "-wal", "-shm" })
            {
                File.Delete(_db + suffix);
            }
        }
    }
}

[Workflow]
public class GreetingWorkflow
{
    private bool _go;

    [WorkflowRun]
    public async Task<string> RunAsync(string name)
    {
        var greeting = await Workflow.ExecuteActivityAsync(
            () => GreetingActivities.Greet(name),
            new ActivityOptions { StartToCloseTimeout = TimeSpan.FromSeconds(30) });
        await Workflow.WaitConditionAsync(() => _go);
        return greeting + "!";
    }

    [WorkflowSignal]
    public Task GoAsync()
    {
        _go = true;
        return Task.CompletedTask;
    }
}

public static class GreetingActivities
{
    [Activity]
    public static string Greet(string name) => $"Merhaba {name}";

    /// <summary>İlk iki denemede başarısız olur.</summary>
    [Activity]
    public static string Flaky()
    {
        int attempt = ActivityExecutionContext.Current.Info.Attempt;
        return attempt < 3 ? throw new InvalidOperationException($"attempt {attempt} fails") : $"attempt {attempt}";
    }

    /// <summary>Workflow task süresinden uzun süren iş (local activity olarak).</summary>
    [Activity]
    public static async Task<string> SlowAsync()
    {
        await Task.Delay(TimeSpan.FromSeconds(7), ActivityExecutionContext.Current.CancellationToken);
        return "yavaş";
    }

    /// <summary>İlk denemede ilerlemesini heartbeat'le bildirip düşer; ikinci deneme oradan sürer.</summary>
    [Activity]
    public static async Task<string> ResumeAsync()
    {
        var info = ActivityExecutionContext.Current.Info;
        if (info.Attempt == 1)
        {
            ActivityExecutionContext.Current.Heartbeat("adım-1");
            throw new InvalidOperationException("yarıda kaldı");
        }
        return $"kaldığı yerden: {await info.HeartbeatDetailAtAsync<string>(0)}";
    }

    /// <summary>Async tamamlanan activity: kimliğini bildirir, sonucu dışarıdan (ID ile) gelir.</summary>
    public static readonly System.Collections.Concurrent.ConcurrentDictionary<string, TaskCompletionSource<ActivityInfo>> DeferredStarted = new();

    [Activity]
    public static string Deferred()
    {
        var info = ActivityExecutionContext.Current.Info;
        DeferredStarted.GetOrAdd(info.WorkflowId!, _ => new()).TrySetResult(info);
        throw new CompleteAsyncException();
    }

    [Activity]
    public static string Charge() =>
        throw new Temporalio.Exceptions.ApplicationFailureException("kart reddedildi", nonRetryable: true);
}

[Workflow]
public class PatchingWorkflow
{
    public static readonly Temporalio.Common.SearchAttributeKey<string> Key =
        Temporalio.Common.SearchAttributeKey.CreateKeyword("SeyirTestKeyword");

    [WorkflowRun]
    public Task<string> RunAsync()
    {
        Workflow.UpsertMemo(MemoUpdate.ValueSet("durum", "birinci"), MemoUpdate.ValueSet("silinecek", 1));
        string result = Workflow.Patched("v2") ? "yeni" : "eski";
        Workflow.UpsertMemo(MemoUpdate.ValueSet("durum", "ikinci"), MemoUpdate.ValueUnset("silinecek"));
        Workflow.UpsertTypedSearchAttributes(Key.ValueSet("seyir"));
        return Task.FromResult(result);
    }
}

[Workflow]
public class LocalActivityWorkflow
{
    [WorkflowRun]
    public async Task<string> RunAsync(bool slow)
    {
        var options = new LocalActivityOptions
        {
            StartToCloseTimeout = TimeSpan.FromSeconds(30),
            RetryPolicy = new Temporalio.Common.RetryPolicy { InitialInterval = TimeSpan.FromMilliseconds(100), BackoffCoefficient = 1 },
        };
        var flaky = await Workflow.ExecuteLocalActivityAsync(() => GreetingActivities.Flaky(), options);
        var greeting = await Workflow.ExecuteLocalActivityAsync(() => GreetingActivities.Greet("yerel"), options);
        if (slow)
        {
            await Workflow.ExecuteLocalActivityAsync(() => GreetingActivities.SlowAsync(), options);
        }
        return $"{greeting}: {flaky}";
    }

    [WorkflowUpdate]
    public Task<string> PingAsync() => Task.FromResult("pong");
}

[Workflow]
public class DeferredWorkflow
{
    [WorkflowRun]
    public Task<string> RunAsync() => Workflow.ExecuteActivityAsync(() => GreetingActivities.Deferred(),
        new ActivityOptions { StartToCloseTimeout = TimeSpan.FromSeconds(30), HeartbeatTimeout = TimeSpan.FromSeconds(20) });
}

[Workflow]
public class ResumingWorkflow
{
    [WorkflowRun]
    public Task<string> RunAsync() => Workflow.ExecuteActivityAsync(() => GreetingActivities.ResumeAsync(),
        new ActivityOptions
        {
            StartToCloseTimeout = TimeSpan.FromSeconds(30),
            RetryPolicy = new Temporalio.Common.RetryPolicy { InitialInterval = TimeSpan.FromMilliseconds(100) },
        });
}

[Workflow]
public class TimerWorkflow
{
    [WorkflowRun]
    public async Task<string> RunAsync()
    {
        await Workflow.DelayAsync(TimeSpan.FromSeconds(1));
        return "uyandı";
    }
}

[Workflow]
public class FailingActivityWorkflow
{
    [WorkflowRun]
    public async Task<string> RunAsync()
    {
        try
        {
            await Workflow.ExecuteActivityAsync(() => GreetingActivities.Charge(),
                new ActivityOptions { StartToCloseTimeout = TimeSpan.FromSeconds(30) });
            return "beklenmedik başarı";
        }
        catch (Temporalio.Exceptions.ActivityFailureException e) when (e.InnerException is Temporalio.Exceptions.ApplicationFailureException app)
        {
            return $"yakalandı: {app.Message}";
        }
    }
}

[Workflow]
public class FailingWorkflow
{
    [WorkflowRun]
    public Task<string> RunAsync() => Task.FromException<string>(new Temporalio.Exceptions.ApplicationFailureException("sipariş geçersiz"));
}

[Workflow]
public class RetryingWorkflow
{
    [WorkflowRun]
    public Task<string> RunAsync() => Workflow.ExecuteActivityAsync(() => GreetingActivities.Flaky(), new ActivityOptions
    {
        StartToCloseTimeout = TimeSpan.FromSeconds(30),
        RetryPolicy = new Temporalio.Common.RetryPolicy { InitialInterval = TimeSpan.FromMilliseconds(100), MaximumAttempts = 5 },
    });
}

/// <summary>Verilen workflow'a Go signal'ı gönderir; teslim edilemezse "failed" döner.</summary>
[Workflow]
public class SignalerWorkflow
{
    [WorkflowRun]
    public async Task<string> RunAsync(string target)
    {
        try
        {
            await Workflow.GetExternalWorkflowHandle<GreetingWorkflow>(target).SignalAsync(wf => wf.GoAsync());
            return "sent";
        }
        catch (Temporalio.Exceptions.FailureException)
        {
            return "failed";
        }
    }
}

/// <summary>
/// Bir child'ın sonucunu, başarısız bir child'ın hatasını ve aynı ID'yle çalışan bir child varken ikinci başlatmanın
/// reddini birleştirir.
/// </summary>
[Workflow]
public class ParentWorkflow
{
    [WorkflowRun]
    public async Task<string> RunAsync()
    {
        string id = Workflow.Info.WorkflowId;
        string ok = await Workflow.ExecuteChildWorkflowAsync((TimerlessWorkflow wf) => wf.RunAsync(), new() { Id = $"{id}-ok" });
        string failed;
        try
        {
            await Workflow.ExecuteChildWorkflowAsync((FailingWorkflow wf) => wf.RunAsync(), new() { Id = $"{id}-fail" });
            failed = "unexpected";
        }
        catch (Temporalio.Exceptions.ChildWorkflowFailureException e)
        {
            failed = "failed: " + e.InnerException?.Message;
        }
        var waiting = await Workflow.StartChildWorkflowAsync((WaitingWorkflow wf) => wf.RunAsync(),
            new() { Id = $"{id}-wait", ParentClosePolicy = Temporalio.Workflows.ParentClosePolicy.Abandon });
        string duplicate;
        try
        {
            await Workflow.StartChildWorkflowAsync((WaitingWorkflow wf) => wf.RunAsync(), new() { Id = $"{id}-wait" });
            duplicate = "unexpected";
        }
        catch (Temporalio.Exceptions.WorkflowAlreadyStartedException)
        {
            duplicate = "duplicate";
        }
        _ = waiting; // Abandon: ebeveyn bitince de çalışmaya devam eder
        return $"{ok} | {failed} | {duplicate}";
    }
}

/// <summary>Bir saat bekleyen bir child başlatır ve hemen biter (child varsayılan politikayla sonlandırılmalı).</summary>
[Workflow]
public class AbandoningParentWorkflow
{
    [WorkflowRun]
    public async Task RunAsync(string childId)
    {
        await Workflow.StartChildWorkflowAsync((WaitingWorkflow wf) => wf.RunAsync(), new() { Id = childId });
    }
}

/// <summary>Verilen workflow'un iptalini ister.</summary>
[Workflow]
public class CancelerWorkflow
{
    [WorkflowRun]
    public async Task<string> RunAsync(string target)
    {
        await Workflow.GetExternalWorkflowHandle(target).CancelAsync();
        return "canceled";
    }
}

/// <summary>Bir saatlik timer bekler: iptalde timer da aynı turn'de iptal edilir.</summary>
/// <summary>Update ile adı değişir; doğrulayıcı boş adı reddeder; bitirme update'iyle biter.</summary>
[Workflow]
public class UpdatableWorkflow
{
    private string _name = "?";
    private bool _done;

    [WorkflowRun]
    public async Task<string> RunAsync()
    {
        await Workflow.WaitConditionAsync(() => _done);
        return _name;
    }

    [WorkflowUpdate]
    public Task<string> SetNameAsync(string name)
    {
        var old = _name;
        _name = name;
        return Task.FromResult(old);
    }

    [WorkflowUpdateValidator(nameof(SetNameAsync))]
    public void ValidateSetName(string name)
    {
        if (string.IsNullOrEmpty(name))
        {
            throw new ArgumentException("ad boş");
        }
    }

    [WorkflowUpdate]
    public async Task<string> SlowAsync()
    {
        await Workflow.DelayAsync(TimeSpan.FromSeconds(1));
        return "yavaş";
    }

    [WorkflowUpdate]
    public Task FinishAsync()
    {
        _done = true;
        return Task.CompletedTask;
    }
}

/// <summary>Durumunu query ile gösterir; signal gelince biter.</summary>
[Workflow]
public class QueryableWorkflow
{
    private bool _finish;

    [WorkflowQuery]
    public string State { get; private set; } = "başladı";

    [WorkflowRun]
    public async Task<string> RunAsync()
    {
        State = "bekliyor";
        await Workflow.WaitConditionAsync(() => _finish);
        State = "bitti";
        return State;
    }

    [WorkflowQuery]
    public string Fail() => throw new InvalidOperationException("sorgu hatası");

    [WorkflowUpdate]
    public Task<string> RenameAsync(string state)
    {
        var old = State;
        State = state;
        return Task.FromResult(old);
    }

    [WorkflowSignal]
    public Task FinishAsync()
    {
        _finish = true;
        return Task.CompletedTask;
    }
}

[Workflow]
public class WaitingWorkflow
{
    [WorkflowRun]
    public async Task<string> RunAsync()
    {
        await Workflow.DelayAsync(TimeSpan.FromHours(1));
        return "beklenmedik bitiş";
    }
}

/// <summary>Üçüncü run'a kadar kendini continue-as-new ile yeniden başlatır.</summary>
[Workflow]
public class ContinuingWorkflow
{
    [WorkflowRun]
    public Task<string> RunAsync(int run) => run < 3
        ? throw Workflow.CreateContinueAsNewException((ContinuingWorkflow wf) => wf.RunAsync(run + 1))
        : Task.FromResult($"run {run}");
}

/// <summary>Bir kez continue-as-new yapar, sonra bir saat bekler.</summary>
[Workflow]
public class ContinueThenWaitWorkflow
{
    [WorkflowRun]
    public async Task<string> RunAsync(int run)
    {
        if (run < 2)
        {
            throw Workflow.CreateContinueAsNewException((ContinueThenWaitWorkflow wf) => wf.RunAsync(run + 1));
        }
        await Workflow.DelayAsync(TimeSpan.FromHours(1));
        return "beklenmedik bitiş";
    }
}

/// <summary>İlk denemede başarısız olur; workflow retry politikası yeniden dener.</summary>
[Workflow]
public class FlakyWorkflow
{
    [WorkflowRun]
    public Task<string> RunAsync() => Workflow.Info.Attempt < 2
        ? throw new Temporalio.Exceptions.ApplicationFailureException("ilk deneme")
        : Task.FromResult($"attempt {Workflow.Info.Attempt}");
}

/// <summary>Hemen tamamlanır (cron testi için).</summary>
[Workflow]
public class TimerlessWorkflow
{
    [WorkflowRun]
    public Task<string> RunAsync() => Task.FromResult("tamam");
}
