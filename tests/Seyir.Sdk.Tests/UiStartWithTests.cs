extern alias protocol;
using Grpc.Net.Client;
using protocol::Temporalio.Api.Enums.V1;
using Seyir.Ui.Services;
using Temporalio.Client;
using Temporalio.Worker;
using Temporalio.Workflows;
using OperatorServiceClient = protocol::Temporalio.Api.OperatorService.V1.OperatorService.OperatorServiceClient;
using WorkflowServiceClient = protocol::Temporalio.Api.WorkflowService.V1.WorkflowService.WorkflowServiceClient;

namespace Seyir.Sdk.Tests;

/// <summary>Arayüzün signal-with-start, update-with-start ve reset seçenekleri gerçek bir worker'la.</summary>
public sealed class UiStartWithTests
{
    [Workflow("UiBasket")]
    public sealed class Basket
    {
        private readonly List<string> _items = [];
        private bool _done;

        [WorkflowRun]
        public async Task<string> RunAsync(string owner)
        {
            await Workflow.WaitConditionAsync(() => _done);
            return $"{owner}:{string.Join(',', _items)}";
        }

        [WorkflowSignal("add")]
        public Task AddAsync(string item, int count)
        {
            _items.Add($"{item}x{count}");
            return Task.CompletedTask;
        }

        [WorkflowUpdate("put")]
        public Task<int> PutAsync(string item)
        {
            _items.Add(item);
            return Task.FromResult(_items.Count);
        }

        [WorkflowUpdateValidator(nameof(PutAsync))]
        public void ValidatePut(string item)
        {
            if (item == "yasak")
            {
                throw new ArgumentException("bu ürün eklenemez");
            }
        }

        [WorkflowSignal("done")]
        public Task DoneAsync()
        {
            _done = true;
            return Task.CompletedTask;
        }

        [WorkflowQuery("items")]
        public string Items() => string.Join(',', _items);
    }

    [Fact]
    public async Task Signal_with_start_starts_once_and_then_signals_the_running_workflow()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var channel = GrpcChannel.ForAddress($"http://localhost:{server.Port}");
        var api = Api(channel);
        using var worker = new TemporalWorker(client, new TemporalWorkerOptions("ui-with").AddWorkflow<Basket>());
        await worker.ExecuteAsync(() => Within(async () =>
        {
            var draft = Draft(WorkflowIdConflictPolicy.UseExisting);
            var signal = new StartWithDraft { Kind = StartWithKind.Signal, Name = " add ", Input = "[\"elma\", 2]", Spread = true };
            var first = await api.SignalWithStartAsync("default", draft, signal, "r-1", Ct);
            Assert.True(first.Started);
            // Aynı istek: signal ikinci kez yazılmaz.
            Assert.Equal(first.RunId, (await api.SignalWithStartAsync("default", draft, signal, "r-1", Ct)).RunId);
            var second = await api.SignalWithStartAsync("default", draft, signal, "r-2", Ct);
            Assert.Equal((false, first.RunId), (second.Started, second.RunId));

            var handle = client.GetWorkflowHandle<Basket>(draft.WorkflowId);
            await handle.SignalAsync(w => w.DoneAsync());
            Assert.Equal("ali:elmax2,elmax2", await handle.GetResultAsync<string>());
        }), Ct);
    }

    [Fact]
    public async Task Update_with_start_returns_the_outcome_and_explains_which_operation_failed()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var channel = GrpcChannel.ForAddress($"http://localhost:{server.Port}");
        var api = Api(channel);
        using var worker = new TemporalWorker(client, new TemporalWorkerOptions("ui-with").AddWorkflow<Basket>());
        await worker.ExecuteAsync(() => Within(async () =>
        {
            var draft = Draft(WorkflowIdConflictPolicy.UseExisting);
            var update = new StartWithDraft { Kind = StartWithKind.Update, Name = "put", Input = "\"elma\"" };
            var first = await api.UpdateWithStartAsync("default", draft, update, "u-1", Ct);
            Assert.Equal((true, true, "1"), (first.Start.Started, first.Update.Succeeded, first.Update.Text));
            // Aynı istek aynı sonucu döner; yeni istek çalışan run'a gider.
            var again = await api.UpdateWithStartAsync("default", draft, update, "u-1", Ct);
            Assert.Equal((first.Start.RunId, "1"), (again.Start.RunId, again.Update.Text));
            var second = await api.UpdateWithStartAsync("default", draft, update, "u-2", Ct);
            Assert.Equal((false, first.Start.RunId, "2"), (second.Start.Started, second.Start.RunId, second.Update.Text));

            // Validator'ın reddi istisna değil, sonuçtur.
            var rejected = await api.UpdateWithStartAsync("default", draft,
                new StartWithDraft { Kind = StartWithKind.Update, Name = "put", Input = "\"yasak\"" }, "u-3", Ct);
            Assert.False(rejected.Update.Succeeded);
            Assert.True(rejected.Update.Completed);
            Assert.Contains("bu ürün eklenemez", rejected.Update.Text, StringComparison.Ordinal);

            // Başlatma reddedilirse kendi hatası gösterilir (üst düzey "MultiOperation" mesajı değil).
            draft.ConflictPolicy = WorkflowIdConflictPolicy.Fail;
            var conflict = await Assert.ThrowsAsync<Grpc.Core.RpcException>(() => api.UpdateWithStartAsync("default", draft, update, "u-4", Ct));
            var (title, detail, existing) = StartWithText.Explain(conflict);
            Assert.Equal(("Bu ID kullanılamıyor", true), (title, existing));
            Assert.DoesNotContain("MultiOperation", detail, StringComparison.Ordinal);

            // Duraklatılmış workflow update almaz: başlatma değil update başarısız.
            draft.ConflictPolicy = WorkflowIdConflictPolicy.UseExisting;
            await api.PauseAsync("default", draft.WorkflowId, first.Start.RunId, "", "p-1", Ct);
            var paused = await Assert.ThrowsAsync<Grpc.Core.RpcException>(() => api.UpdateWithStartAsync("default", draft, update, "u-5", Ct));
            var explained = StartWithText.Explain(paused);
            Assert.Equal("Update yapılamadı", explained.Title);
            Assert.Contains("paused", explained.Detail, StringComparison.Ordinal);
        }), Ct);
    }

    [Fact]
    public async Task Reset_carries_only_the_selected_events_to_the_new_run()
    {
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        using var channel = GrpcChannel.ForAddress($"http://localhost:{server.Port}");
        var api = Api(channel);
        using var worker = new TemporalWorker(client, new TemporalWorkerOptions("ui-with").AddWorkflow<Basket>());
        await worker.ExecuteAsync(() => Within(async () =>
        {
            Assert.Equal("sinyalx1,guncelleme", await AfterResetAsync(new ResetReapply()));
            Assert.Equal("sinyalx1", await AfterResetAsync(new ResetReapply { Updates = false }));
            Assert.Equal("guncelleme", await AfterResetAsync(new ResetReapply { Signals = false }));
            Assert.Equal("", await AfterResetAsync(new ResetReapply { Signals = false, Updates = false, Nexus = false }));
            Assert.Equal("sinyalx1", await AfterResetAsync(new ResetReapply { Updates = false }, batch: true));
        }, 60), Ct);

        async Task<string> AfterResetAsync(ResetReapply reapply, bool batch = false)
        {
            string id = $"ui-with-{Guid.NewGuid():N}";
            var handle = await client.StartWorkflowAsync((Basket w) => w.RunAsync("ali"), new WorkflowOptions(id, "ui-with"));
            Assert.Equal("", await handle.QueryAsync(w => w.Items())); // ilk workflow task bitti
            var events = await api.HistoryAsync("default", id, handle.ResultRunId!, 100, Ct);
            long point = events.First(e => e.EventType == EventType.WorkflowTaskCompleted).EventId;
            await handle.SignalAsync(w => w.AddAsync("sinyal", 1));
            await handle.ExecuteUpdateAsync(w => w.PutAsync("guncelleme"));
            string run;
            if (batch)
            {
                // Toplu reset aynı seçenekleri taşır; hedef görünürlükten bulunur.
                string query = $"WorkflowId = {WorkflowFilter.Quote(id)}";
                while ((await api.CountByStatusAsync("default", query, Ct)).Total == 0)
                {
                    await Task.Delay(50, Ct);
                }
                await api.StartBatchAsync("default", new BatchDraft(BatchKind.ResetFirst, query, "", Reapply: reapply), Guid.NewGuid().ToString(), Ct);
                while ((run = (await api.DescribeAsync("default", id, "", Ct)).WorkflowExecutionInfo.Execution.RunId) == handle.ResultRunId)
                {
                    await Task.Delay(50, Ct);
                }
            }
            else
            {
                run = await api.ResetAsync("default", id, handle.ResultRunId!, point, "", reapply, Guid.NewGuid().ToString(), Ct);
            }
            var fresh = client.GetWorkflowHandle<Basket>(id, runId: run);
            await fresh.SignalAsync(w => w.DoneAsync());
            string result = await fresh.GetResultAsync<string>();
            return result["ali:".Length..];
        }
    }

    [Fact]
    public async Task A_read_only_ui_sends_nothing()
    {
        using var channel = GrpcChannel.ForAddress("http://localhost:1"); // çağrı sunucuya gitmeden reddedilir
        var api = new SeyirApi(new WorkflowServiceClient(channel), new OperatorServiceClient(channel));
        var draft = Draft(WorkflowIdConflictPolicy.UseExisting);
        await Assert.ThrowsAsync<InvalidOperationException>(() => api.SignalWithStartAsync("default", draft, new StartWithDraft { Name = "s" }, "r", Ct));
        await Assert.ThrowsAsync<InvalidOperationException>(() => api.UpdateWithStartAsync("default", draft, new StartWithDraft { Name = "u" }, "r", Ct));
    }

    [Fact]
    public void The_cli_line_and_policies_match_the_choice()
    {
        var options = new UiOptions();
        var draft = new StartDraft { WorkflowId = "o-1", Type = "Order", TaskQueue = "orders", ConflictPolicy = WorkflowIdConflictPolicy.UseExisting };
        const string common = "--workflow-id o-1 --type Order --task-queue orders --id-conflict-policy UseExisting";
        Assert.Equal($"temporal workflow signal-with-start {common} --signal-name add --signal-input '\"a b\"' --signal-input 2 --namespace default",
            StartWithText.Cli(options, "default", draft, new StartWithDraft { Kind = StartWithKind.Signal, Name = "add", Input = "[\"a b\", 2]", Spread = true }).Text);
        Assert.Equal($"temporal workflow execute-update-with-start {common} --update-name put --namespace default",
            StartWithText.Cli(options, "default", draft, new StartWithDraft { Kind = StartWithKind.Update, Name = "put" }).Text);
        Assert.Equal(StartForm.Cli(options, "default", draft).Text, StartWithText.Cli(options, "default", draft, new StartWithDraft()).Text);
        Assert.DoesNotContain(StartWithText.ConflictPolicies(StartWithKind.Signal), p => p.Value == WorkflowIdConflictPolicy.Fail); // sunucu reddeder

        var batch = new BatchDraft(BatchKind.ResetLast, "q", "", Reapply: new ResetReapply { Signals = false, Updates = false });
        Assert.Contains("--type LastWorkflowTask --reapply-exclude Signal --reapply-exclude Update --query", CliCommands.ForBatchStart(options, "default", batch).Text,
            StringComparison.Ordinal);
        Assert.True(new ResetReapply { Nexus = false }.CliLacksNexus);
        Assert.Equal("--reapply-exclude All ", new ResetReapply { Signals = false, Updates = false, Nexus = false }.CliFlags());
    }

    private static SeyirApi Api(GrpcChannel channel) =>
        new(new WorkflowServiceClient(channel), new OperatorServiceClient(channel), options: new UiOptions(ReadOnly: false));

    private static StartDraft Draft(WorkflowIdConflictPolicy conflict) => new()
    {
        WorkflowId = $"ui-with-{Guid.NewGuid():N}", Type = "UiBasket", TaskQueue = "ui-with", Input = "\"ali\"", ConflictPolicy = conflict,
    };
}
