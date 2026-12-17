using System.Collections.Concurrent;
using System.Diagnostics;
using Seyir.Core;
using Temporalio.Client;
using Temporalio.Exceptions;

namespace Seyir.Sdk.Tests;

/// <summary>Tamamlanan Seyir span'larını toplar. Dinleyici süreç geneli: testler span'ları kendi workflow kimliğiyle süzer.</summary>
internal sealed class SpanRecorder : IDisposable
{
    private readonly ActivityListener _listener;

    public SpanRecorder()
    {
        _listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == SeyirTracing.Name,
            Sample = (ref _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = Spans.Enqueue,
        };
        ActivitySource.AddActivityListener(_listener);
    }

    public ConcurrentQueue<Activity> Spans { get; } = new();

    public static object? Tag(Activity span, string key) => span.GetTagItem(key);

    public async Task<Activity> WaitAsync(Func<Activity, bool> match, string what)
    {
        var deadline = DateTime.UtcNow.AddSeconds(30);
        while (DateTime.UtcNow < deadline)
        {
            if (Spans.FirstOrDefault(match) is { } span)
            {
                return span;
            }
            await Task.Delay(50, Ct);
        }
        throw new Xunit.Sdk.XunitException($"No span: {what}. Seen: {string.Join(", ", Spans.Select(s => s.DisplayName).Distinct())}");
    }

    public void Dispose() => _listener.Dispose();
}

/// <summary>
/// Span'lar Temporal sunucusunun adlarıyla açılır (otelgrpc RPC span'ları, persistence.&lt;Store&gt;/&lt;Method&gt;,
/// queue.Execute/&lt;TaskType&gt;) ve aynı öznitelikleri taşır (temporalWorkflowID, temporalRunID); store span'ı RPC'nin
/// altında, gelen traceparent RPC span'ının ebeveynidir.
/// </summary>
public sealed class TracingTests
{
    private const string StartName = "temporal.api.workflowservice.v1.WorkflowService/StartWorkflowExecution";

    [Fact]
    public async Task Rpc_persistence_and_queue_spans_use_temporal_names_attributes_and_parents()
    {
        using var spans = new SpanRecorder();
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        string id = $"tracing-{Guid.NewGuid():N}";
        var options = new WorkflowOptions(id, "tracing-queue");
        var handle = await client.StartWorkflowAsync("Absent", [], options);
        await Assert.ThrowsAsync<WorkflowAlreadyStartedException>(() => client.StartWorkflowAsync("Absent", [], options));

        var start = await spans.WaitAsync(s => s.DisplayName == StartName && Equals(SpanRecorder.Tag(s, SeyirTracing.WorkflowIdKey), id)
            && Equals(SpanRecorder.Tag(s, "rpc.grpc.status_code"), 0), "accepted start");
        Assert.Equal(ActivityKind.Server, start.Kind);
        Assert.Equal("grpc", SpanRecorder.Tag(start, "rpc.system"));
        Assert.Equal("temporal.api.workflowservice.v1.WorkflowService", SpanRecorder.Tag(start, "rpc.service"));
        Assert.Equal("StartWorkflowExecution", SpanRecorder.Tag(start, "rpc.method"));
        Assert.Equal(handle.FirstExecutionRunId, SpanRecorder.Tag(start, SeyirTracing.RunIdKey)); // yanıttan
        Assert.Equal(ActivityStatusCode.Unset, start.Status);
        Assert.Equal(default, start.ParentSpanId); // istemci traceparent göndermedi: kök

        var create = await spans.WaitAsync(s => s.DisplayName == "persistence.ExecutionStore/CreateWorkflowExecution"
            && s.ParentSpanId == start.SpanId, "store span under the RPC");
        Assert.Equal(start.TraceId, create.TraceId);
        Assert.Equal("ExecutionStore", SpanRecorder.Tag(create, "persistence.store"));
        Assert.Equal("CreateWorkflowExecution", SpanRecorder.Tag(create, "persistence.method"));

        // Zaten çalışan workflow: istemci hatası; span hatalı sayılmaz ama istisna olayını taşır.
        var rejected = await spans.WaitAsync(s => s.DisplayName == StartName && Equals(SpanRecorder.Tag(s, SeyirTracing.WorkflowIdKey), id)
            && Equals(SpanRecorder.Tag(s, "rpc.grpc.status_code"), 6), "rejected start");
        Assert.Equal(ActivityStatusCode.Unset, rejected.Status);
        Assert.Contains(rejected.Events, e => e.Name == "exception");

        var dispatch = await spans.WaitAsync(s => s.DisplayName == "queue.Execute/TransferWorkflowTask"
            && Equals(SpanRecorder.Tag(s, SeyirTracing.WorkflowIdKey), id), "dispatch task");
        Assert.Equal(ActivityKind.Consumer, dispatch.Kind);
        Assert.Equal(handle.FirstExecutionRunId, SpanRecorder.Tag(dispatch, SeyirTracing.RunIdKey));
        Assert.Equal("TransferWorkflowTask", SpanRecorder.Tag(dispatch, "queue.task.type"));
        Assert.IsType<long>(SpanRecorder.Tag(dispatch, "queue.task.id"));

        await handle.TerminateAsync("bitti");
    }

    [Fact]
    public async Task Incoming_traceparent_is_the_parent_of_the_rpc_span()
    {
        using var spans = new SpanRecorder();
        await using var server = await TestServer.StartAsync();
        var client = await server.ConnectAsync();
        var trace = ActivityTraceId.CreateRandom();
        var caller = ActivitySpanId.CreateRandom();
        string id = $"tracing-{Guid.NewGuid():N}";

        await Assert.ThrowsAsync<RpcException>(() => client.GetWorkflowHandle(id).DescribeAsync(new WorkflowDescribeOptions
        {
            Rpc = new RpcOptions { Metadata = [new("traceparent", $"00-{trace}-{caller}-01")] },
        }));

        var describe = await spans.WaitAsync(s => s.DisplayName == "temporal.api.workflowservice.v1.WorkflowService/DescribeWorkflowExecution"
            && Equals(SpanRecorder.Tag(s, SeyirTracing.WorkflowIdKey), id), "describe");
        Assert.Equal(trace, describe.TraceId);
        Assert.Equal(caller, describe.ParentSpanId);
        Assert.Equal(5, SpanRecorder.Tag(describe, "rpc.grpc.status_code")); // NotFound: istemci hatası
        Assert.Equal(ActivityStatusCode.Unset, describe.Status);
    }
    /// <summary>
    /// Varsayılan log ayarıyla (Microsoft.AspNetCore.Hosting.Diagnostics = None) ASP.NET Core istek başına activity açmaz;
    /// yapılandırma o kategoriyi açınca açar (testin kendisi doğru şeyi gözlüyor mu).
    /// </summary>
    [Theory]
    [InlineData(null, false)]
    [InlineData("Information", true)]
    public async Task Hosting_request_activity_is_created_only_when_its_logger_is_enabled(string? level, bool expected)
    {
        int hosting = 0;
        void Count(object? sender, ActivityChangedEventArgs e)
        {
            if (e.Current?.OperationName == "Microsoft.AspNetCore.Hosting.HttpRequestIn")
            {
                Interlocked.Increment(ref hosting);
            }
        }
        string[] extra = level is null ? [] : [$"--Logging:LogLevel:Microsoft.AspNetCore.Hosting.Diagnostics={level}"];
        await using var server = await TestServer.StartAsync(TestServer.NewDatabasePath(), TestServer.FreePort(), true, extra);
        var client = await server.ConnectAsync();
        Activity.CurrentChanged += Count;
        try
        {
            for (int i = 0; i < 5; i++)
            {
                await Assert.ThrowsAsync<RpcException>(() => client.GetWorkflowHandle($"hosting-{Guid.NewGuid():N}").DescribeAsync());
            }
        }
        finally
        {
            Activity.CurrentChanged -= Count;
        }
        Assert.Equal(expected, Volatile.Read(ref hosting) > 0);
    }
}
