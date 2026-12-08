extern alias protocol;
using Google.Protobuf;
using Grpc.Net.Client;
using Seyir.Ui.Services;
using Temporalio.Client;
using Temporalio.Worker;
using Temporalio.Workflows;
using protocol::Temporalio.Api.Common.V1;
using protocol::Temporalio.Api.Enums.V1;
using OperatorServiceClient = protocol::Temporalio.Api.OperatorService.V1.OperatorService.OperatorServiceClient;
using WorkflowServiceClient = protocol::Temporalio.Api.WorkflowService.V1.WorkflowService.WorkflowServiceClient;

namespace Seyir.Sdk.Tests;

/// <summary>Arayüzün workflow başlatma formu (plan G3): başlatma, ID politikaları, "benzerini başlat", CLI karşılığı.</summary>
public sealed class UiStartTests
{
    [Workflow]
    public sealed class Greeter
    {
        private bool _done;

        [WorkflowRun]
        public async Task<string> RunAsync(string name, int count)
        {
            await Workflow.WaitConditionAsync(() => _done);
            return $"{name}{count}";
        }

        [WorkflowSignal]
        public Task FinishAsync()
        {
            _done = true;
            return Task.CompletedTask;
        }
    }

    [Fact]
    public async Task The_form_starts_a_workflow_honours_id_policies_and_copies_a_run()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = GrpcChannel.ForAddress($"http://localhost:{server.Port}");
        var api = new SeyirApi(new WorkflowServiceClient(channel), new OperatorServiceClient(channel), options: new UiOptions(ReadOnly: false));
        var client = await TemporalClient.ConnectAsync(new TemporalClientConnectOptions($"localhost:{server.Port}"));
        string queue = $"ui-start-{Guid.NewGuid():N}";
        using var worker = new TemporalWorker(client, new TemporalWorkerOptions(queue).AddWorkflow<Greeter>());
        await worker.ExecuteAsync(() => Within(async () =>
        {
            var draft = new StartDraft
            {
                WorkflowId = $"start-{Guid.NewGuid():N}", Type = "Greeter", TaskQueue = queue,
                Input = "[\"merhaba\", 3]", Spread = true, RunTimeout = "1h",
            };
            var started = await api.StartAsync("default", draft, "req-1", Ct);
            Assert.True(started.Started);
            Assert.Equal(started, await api.StartAsync("default", draft, "req-1", Ct)); // aynı istek kimliği: aynı run

            // Çalışan run varken varsayılan politika hata verir; UseExisting çalışan run'ı döndürür.
            var conflict = await Assert.ThrowsAsync<Grpc.Core.RpcException>(() => api.StartAsync("default", draft, "req-2", Ct));
            Assert.True(StartText.Explain(conflict).Existing);
            draft.ConflictPolicy = WorkflowIdConflictPolicy.UseExisting;
            Assert.Equal((false, started.RunId), ((await api.StartAsync("default", draft, "req-3", Ct)) is var reuse ? (reuse.Started, reuse.RunId) : default));

            var like = await api.LikeAsync("default", draft.WorkflowId, started.RunId, Ct);
            Assert.NotNull(like);
            Assert.Equal(("Greeter", queue, "[\"merhaba\", 3]", true, "1h", false),
                (like.Type, like.TaskQueue, like.Input, like.Spread, like.RunTimeout, like.InputNotCopied));
            Assert.StartsWith(draft.WorkflowId + "-", like.WorkflowId, StringComparison.Ordinal);

            // Görünürlük eventual (catalog okuması bildirimden sonra kısa süre bekler): öneriler satır yazılınca gelir.
            var suggestions = await api.StartSuggestionsAsync("default", Ct);
            for (var deadline = DateTime.UtcNow.AddSeconds(10); !suggestions.Types.Contains("Greeter") && DateTime.UtcNow < deadline;)
            {
                await Task.Delay(50, Ct);
                suggestions = await api.StartSuggestionsAsync("default", Ct);
            }
            Assert.Contains("Greeter", suggestions.Types);
            Assert.Contains(queue, suggestions.TaskQueues);

            var handle = client.GetWorkflowHandle<Greeter>(draft.WorkflowId, started.RunId);
            await handle.SignalAsync(w => w.FinishAsync());
            Assert.Equal("merhaba3", await handle.GetResultAsync<string>());

            // Kapanmış run varken RejectDuplicate yeni run'a izin vermez.
            draft.ReusePolicy = WorkflowIdReusePolicy.RejectDuplicate;
            draft.ConflictPolicy = WorkflowIdConflictPolicy.Unspecified;
            Assert.Equal(Grpc.Core.StatusCode.AlreadyExists,
                (await Assert.ThrowsAsync<Grpc.Core.RpcException>(() => api.StartAsync("default", draft, "req-4", Ct))).StatusCode);
        }), Ct);
    }

    [Fact]
    public async Task A_read_only_ui_does_not_start_workflows()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = GrpcChannel.ForAddress($"http://localhost:{server.Port}");
        var api = new SeyirApi(new WorkflowServiceClient(channel), new OperatorServiceClient(channel));
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            api.StartAsync("default", new StartDraft { WorkflowId = "x", Type = "T", TaskQueue = "q" }, "r", Ct));
    }

    [Theory]
    [InlineData("90s", 90_000)]
    [InlineData("10m", 600_000)]
    [InlineData("1h30m", 5_400_000)]
    [InlineData(" 2d ", 172_800_000)]
    [InlineData("1.5s", 1_500)]
    [InlineData("250ms", 250)]
    public void Durations_use_the_cli_format(string text, long milliseconds)
    {
        var parsed = StartForm.ParseDuration(text);
        Assert.Equal(TimeSpan.FromMilliseconds(milliseconds), parsed);
        Assert.Equal(parsed, StartForm.ParseDuration(StartForm.FormatDuration(parsed)));
    }

    [Fact]
    public void Bad_durations_and_inputs_are_explained()
    {
        Assert.Null(StartForm.ParseDuration(" "));
        Assert.Throws<FormatException>(() => StartForm.ParseDuration("10"));
        Assert.Throws<FormatException>(() => StartForm.ParseDuration("5 dakika"));
        Assert.Throws<FormatException>(() => StartForm.ParseDuration("0s"));
        Assert.Equal(("1h30m", "2d", ""), (StartForm.FormatDuration(TimeSpan.FromMinutes(90)), StartForm.FormatDuration(TimeSpan.FromDays(2)), StartForm.FormatDuration(null)));

        static Payload P(string encoding, string data) => new()
        {
            Metadata = { ["encoding"] = ByteString.CopyFromUtf8(encoding) }, Data = ByteString.CopyFromUtf8(data),
        };
        Assert.Equal(("{\"a\":1}", false, true), StartForm.ArgsText(new Payloads { Payloads_ = { P("json/plain", "{\"a\":1}") } }));
        Assert.Equal(("[\"x\", null]", true, true), StartForm.ArgsText(new Payloads { Payloads_ = { P("json/plain", "\"x\""), P("binary/null", "") } }));
        Assert.Equal(("", false, false), StartForm.ArgsText(new Payloads { Payloads_ = { P("binary/protobuf", "\u0008\u0001") } }));
    }

    [Fact]
    public void The_cli_line_matches_the_form()
    {
        var draft = new StartDraft
        {
            WorkflowId = "o-1", Type = "Order", TaskQueue = "orders", Input = "[\"a b\", 2]", Spread = true, RunTimeout = "10m",
            ConflictPolicy = WorkflowIdConflictPolicy.UseExisting, ReusePolicy = WorkflowIdReusePolicy.RejectDuplicate,
        };
        Assert.Equal(
            "temporal workflow start --workflow-id o-1 --type Order --task-queue orders --input '\"a b\"' --input 2 --run-timeout 10m"
            + " --id-reuse-policy RejectDuplicate --id-conflict-policy UseExisting --namespace default",
            StartForm.Cli(new UiOptions(), "default", draft).Text);
        Assert.Contains("--type '<tip>'", StartForm.Cli(new UiOptions(), "default", new StartDraft()).Text, StringComparison.Ordinal);
    }
}
