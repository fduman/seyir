extern alias protocol;
using Grpc.Net.Client;
using Seyir.Ui.Services;
using Temporalio.Client;
using Temporalio.Worker;
using Temporalio.Workflows;
using OperatorServiceClient = protocol::Temporalio.Api.OperatorService.V1.OperatorService.OperatorServiceClient;
using WorkflowServiceClient = protocol::Temporalio.Api.WorkflowService.V1.WorkflowService.WorkflowServiceClient;

namespace Seyir.Sdk.Tests;

/// <summary>Arayüzün sorgu sekmesi (plan G1) gerçek bir sunucu ve .NET worker'ına karşı: yığın izi, tanımlar, query, Update.</summary>
public sealed class UiInteractTests
{
    [Workflow]
    public sealed class Counter
    {
        private string _name = "başlangıç";
        private bool _done;

        [WorkflowRun]
        public async Task<string> RunAsync()
        {
            await Workflow.WaitConditionAsync(() => _done);
            return _name;
        }

        /// <summary>Şu anki ad.
        /// İkinci satır özete girmez.</summary>
        [WorkflowQuery("status", Description = "Şu anki ad.\nİkinci satır özete girmez.")]
        public string Status() => _name;

        [WorkflowQuery("echo")]
        public string Echo(string a, int b) => $"{a}:{b}";

        [WorkflowUpdate("rename", Description = "Adı değiştirir")]
        public Task<string> RenameAsync(string name)
        {
            _name = name;
            return Task.FromResult(name);
        }

        [WorkflowUpdateValidator(nameof(RenameAsync))]
        public void ValidateRename(string name)
        {
            if (string.IsNullOrWhiteSpace(name))
            {
                throw new ArgumentException("ad boş olamaz");
            }
        }

        [WorkflowSignal("finish")]
        public Task FinishAsync()
        {
            _done = true;
            return Task.CompletedTask;
        }
    }

    [Fact]
    public async Task The_query_tab_reads_the_stack_trace_definitions_and_queries_and_sends_updates()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = GrpcChannel.ForAddress($"http://localhost:{server.Port}");
        var api = new SeyirApi(new WorkflowServiceClient(channel), new OperatorServiceClient(channel), options: new UiOptions(ReadOnly: false));
        var client = await TemporalClient.ConnectAsync(new TemporalClientConnectOptions($"localhost:{server.Port}"));
        string queue = $"ui-interact-{Guid.NewGuid():N}";
        using var worker = new TemporalWorker(client, new TemporalWorkerOptions(queue) { WorkflowStackTrace = WorkflowStackTrace.Normal }.AddWorkflow<Counter>());
        await worker.ExecuteAsync(() => Within(async () =>
        {
            var handle = await client.StartWorkflowAsync((Counter w) => w.RunAsync(), new WorkflowOptions($"interact-{Guid.NewGuid():N}", queue));
            string run = handle.ResultRunId!;

            var meta = await api.MetadataAsync("default", handle.Id, run, Ct);
            Assert.NotNull(meta);
            Assert.Contains(meta.Definition.QueryDefinitions, q => q.Name == "status" && q.Description.StartsWith("Şu anki ad.", StringComparison.Ordinal));
            Assert.Contains(meta.Definition.UpdateDefinitions, u => u.Name == "rename");
            Assert.Contains(meta.Definition.SignalDefinitions, s => s.Name == "finish");

            Assert.Equal("\"başlangıç\"", (await api.QueryAsync("default", handle.Id, run, "status", null, Ct)).Text);
            Assert.Equal("\"x:2\"", (await api.QueryAsync("default", handle.Id, run, "echo", SeyirApi.JsonArgs("[\"x\", 2]", spread: true), Ct)).Text);
            var stack = await api.QueryAsync("default", handle.Id, run, SeyirApi.StackTraceQuery, null, Ct);
            Assert.False(string.IsNullOrWhiteSpace(stack.Text));
            // Kod WaitConditionAsync'te bekliyor: bekleme noktası çağıran satırıyla bulunur (arayüzdeki bekleme ayrıntısı).
            var point = WaitPoint.Find(stack.Text);
            Assert.NotNull(point);
            Assert.Equal("Workflow.WaitConditionAsync", point.Call);
            Assert.StartsWith("Seyir.Sdk.Tests.UiInteractTests.Counter.RunAsync() in UiInteractTests.cs:line ", point.At, StringComparison.Ordinal);

            var renamed = await api.UpdateAsync("default", handle.Id, run, "rename", SeyirApi.JsonArgs("\"yeni\"", spread: false), "u-1", Ct);
            Assert.Equal((true, "\"yeni\""), (renamed.Succeeded, renamed.Text));
            var again = await api.UpdateAsync("default", handle.Id, run, "rename", SeyirApi.JsonArgs("\"başka\"", spread: false), "u-1", Ct);
            Assert.Equal("\"yeni\"", again.Text); // aynı Update kimliği: aynı sonuç, ikinci kez uygulanmaz
            var rejected = await api.UpdateAsync("default", handle.Id, run, "rename", SeyirApi.JsonArgs("\"  \"", spread: false), "u-2", Ct);
            Assert.False(rejected.Succeeded);
            Assert.Contains("ad boş olamaz", rejected.Text, StringComparison.Ordinal);

            var unknown = await Assert.ThrowsAsync<Grpc.Core.RpcException>(() => api.QueryAsync("default", handle.Id, run, "yok", null, Ct));
            Assert.Equal("Worker query'yi reddetti", InteractText.Explain(unknown, "yok").Title);

            await handle.SignalAsync(w => w.FinishAsync());
            Assert.Equal("yeni", await handle.GetResultAsync());
            // Kapanmış run'a da query yapılabilir (worker geçmişi yeniden oynatır).
            Assert.Equal("\"yeni\"", (await api.QueryAsync("default", handle.Id, run, "status", null, Ct)).Text);
        }), Ct);
    }

    [Fact]
    public async Task A_dotnet_worker_without_stack_traces_gets_an_explanation()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = GrpcChannel.ForAddress($"http://localhost:{server.Port}");
        var api = new SeyirApi(new WorkflowServiceClient(channel), new OperatorServiceClient(channel));
        var client = await TemporalClient.ConnectAsync(new TemporalClientConnectOptions($"localhost:{server.Port}"));
        string queue = $"ui-nostack-{Guid.NewGuid():N}";
        using var worker = new TemporalWorker(client, new TemporalWorkerOptions(queue).AddWorkflow<Counter>());
        await worker.ExecuteAsync(() => Within(async () =>
        {
            var handle = await client.StartWorkflowAsync((Counter w) => w.RunAsync(), new WorkflowOptions($"nostack-{Guid.NewGuid():N}", queue));
            var error = await Assert.ThrowsAsync<Grpc.Core.RpcException>(() =>
                api.QueryAsync("default", handle.Id, handle.ResultRunId!, SeyirApi.StackTraceQuery, null, Ct));
            var (title, detail) = InteractText.Explain(error, SeyirApi.StackTraceQuery);
            Assert.Equal("Worker yığın izini vermedi", title);
            Assert.Contains("WorkflowStackTrace", detail, StringComparison.Ordinal);
            // Salt okunur arayüz Update'i sunucuya göndermez.
            await Assert.ThrowsAsync<InvalidOperationException>(() => api.UpdateAsync("default", handle.Id, "", "rename", null, "u", Ct));
            await handle.TerminateAsync("bitti");
        }), Ct);
    }

    [Fact]
    public void The_wait_point_is_found_in_each_sdks_stack_trace()
    {
        // .NET (gerçek cevap, JSON dizgisi olarak).
        var dotnet = WaitPoint.Find("\"Task waiting at:\\n   at Temporalio.Workflows.Workflow.WaitConditionAsync(Func`1 conditionCheck, Nullable`1 cancellationToken)\\n"
            + "   at Shop.Approval.RunAsync() in /src/Shop/Approval.cs:line 24\\n   at System.Runtime.CompilerServices.AsyncMethodBuilderCore.Start[TStateMachine](TStateMachine& stateMachine)\"");
        Assert.Equal(new WaitPoint("Workflow.WaitConditionAsync", "Shop.Approval.RunAsync() in Approval.cs:line 24", "Shop.Approval.RunAsync() in /src/Shop/Approval.cs:line 24"), dotnet);
        // TypeScript.
        var ts = WaitPoint.Find("Error\n    at condition (/app/node_modules/@temporalio/workflow/lib/internals.js:10:5)\n    at approval (/app/src/workflows.ts:12:9)\n");
        Assert.Equal(("condition", "approval (workflows.ts:12:9)"), (ts!.Call, ts.At));
        // Go.
        var go = WaitPoint.Find("coroutine root [blocked on chan-1.Receive]:\ngo.temporal.io/sdk/internal.(*workflowEnvironmentInterceptor).Await(0xc0, {0x1, 0x2}, 0xc1)\n"
            + "\t/go/pkg/mod/go.temporal.io/sdk@v1.30.0/internal/workflow.go:100 +0x1\ngo.temporal.io/sdk/workflow.Await(...)\n\t/go/pkg/mod/go.temporal.io/sdk@v1.30.0/workflow/workflow.go:50\n"
            + "main.Approval({0x1, 0x2}, {0x3})\n\t/app/approval.go:42 +0x9");
        Assert.Equal(("workflow.Await", "main.Approval({0x1, 0x2}, {0x3})"), (go!.Call, go.At));
        // Python: asyncio askıdaki coroutine'in yalnızca en üst çerçevesini verir; bekleme satırı görünmez.
        Assert.Null(WaitPoint.Find("\"Stack for <Task pending name='run (workflow: ChatbotWorkflow)'> (most recent call last):\\n  File \\\"/venv/lib/python3.13/site-packages/temporalio/worker/_workflow_instance.py\\\", line 2921, in _run_top_level_workflow_function\\n    await coro\""));
        // Bir activity bekleniyor: koşul beklemesi yok.
        Assert.Null(WaitPoint.Find("Task waiting at:\n   at Temporalio.Workflows.Workflow.ExecuteActivityAsync()\n   at Shop.Approval.RunAsync() in /src/Approval.cs:line 20"));
        Assert.Null(WaitPoint.Find(null));
    }

    [Fact]
    public void Arguments_are_one_value_or_a_spread_array()
    {
        Assert.Null(SeyirApi.JsonArgs("  ", spread: true));
        Assert.Equal("[1,2]", Assert.Single(SeyirApi.JsonArgs("[1,2]", spread: false)!.Payloads_).Data.ToStringUtf8());
        Assert.Equal(["\"a\"", "{\"b\": 1}"], SeyirApi.JsonArgs("[\"a\", {\"b\": 1}]", spread: true)!.Payloads_.Select(p => p.Data.ToStringUtf8()));
        Assert.Throws<FormatException>(() => SeyirApi.JsonArgs("{}", spread: true));
        Assert.ThrowsAny<System.Text.Json.JsonException>(() => SeyirApi.JsonArgs("{", spread: false));
    }
}
