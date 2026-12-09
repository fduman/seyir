using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using Grpc.Core;
using Microsoft.Extensions.DependencyInjection;
using OpenTelemetry.Metrics;
using Seyir.Core;
using Seyir.Core.Ports;
using Seyir.Observability;
using Seyir.Server;
using Temporalio.Client;
using Temporalio.Exceptions;

namespace Seyir.Sdk.Tests;

/// <summary>
/// Metrikler Temporal sunucusunun adları, etiketleri ve hata türü değerleriyle çıkar: Temporal için kurulmuş panolar
/// ve uyarılar aynı sorgularla çalışır. Dinleyici süreç geneli; ölçümler testin kendi meter'ıyla süzülür.
/// </summary>
public sealed class MetricsTests
{
    private sealed record Measurement(string Instrument, string? Unit, long Value, IReadOnlyDictionary<string, object?> Tags);

    private sealed class Recorder : IDisposable
    {
        private readonly MeterListener _listener = new();

        public Recorder(Meter meter)
        {
            _listener.InstrumentPublished = (instrument, l) =>
            {
                if (ReferenceEquals(instrument.Meter, meter))
                {
                    l.EnableMeasurementEvents(instrument);
                }
            };
            _listener.SetMeasurementEventCallback<long>((instrument, value, tags, _) =>
            {
                var copy = new Dictionary<string, object?>(StringComparer.Ordinal);
                foreach (var tag in tags)
                {
                    copy[tag.Key] = tag.Value;
                }
                Measurements.Enqueue(new Measurement(instrument.Name, instrument.Unit, value, copy));
            });
            _listener.Start();
        }

        public ConcurrentQueue<Measurement> Measurements { get; } = new();

        public bool Has(string instrument, params (string Key, string Value)[] tags) => Measurements.Any(m => m.Instrument == instrument
            && tags.All(t => m.Tags.TryGetValue(t.Key, out var v) && Equals(v, t.Value)));

        /// <summary>Gözlemlenebilir enstrümanları okutur.</summary>
        public void Collect() => _listener.RecordObservableInstruments();

        public void Dispose() => _listener.Dispose();
    }

    /// <summary>
    /// İstemcinin verdiği bir değeri (gerçek namespace, task queue, workflow ya da activity tipi) taşıyan her ölçüm, yüksek seri
    /// sınırı verilen bir metrikte olmalı (<see cref="SeyirMetrics.IsHighCardinality"/>); öbürlerinin sınırı 2000.
    /// </summary>
    private static void AssertClientTaggedMetricsAreHighCardinality(Recorder recorder) =>
        Assert.All(recorder.Measurements.Where(m =>
                (m.Tags.TryGetValue("namespace", out var ns) && !Equals(ns, SeyirMetrics.Unknown))
                || m.Tags.ContainsKey("taskqueue") || m.Tags.ContainsKey("workflowType") || m.Tags.ContainsKey("activityType")),
            m => Assert.True(SeyirMetrics.IsHighCardinality(m.Instrument), $"{m.Instrument} istemci değeriyle etiketleniyor ama seri sınırı düşük"));

    private static SeyirMetrics NewMetrics(Seyir.Core.Queues.QueueReadCounters? queueReads = null) =>
        new(new ServiceCollection().AddMetrics().BuildServiceProvider().GetRequiredService<IMeterFactory>()) { QueueReads = queueReads };

    [Fact]
    public async Task Rpc_and_persistence_metrics_use_temporal_names_tags_and_error_types()
    {
        await using var server = await TestServer.StartAsync();
        using var recorder = new Recorder(server.Services.GetRequiredService<SeyirMetrics>().Meter);
        string ns = $"metrics-{Guid.NewGuid():N}";
        var client = await TemporalClient.ConnectAsync(new TemporalClientConnectOptions($"localhost:{server.Port}") { Namespace = ns });
        await Operator.RegisterNamespaceAsync(client, ns);
        var options = new WorkflowOptions($"metrics-{Guid.NewGuid():N}", "metrics-queue");
        var handle = await client.StartWorkflowAsync("Absent", [], options);
        await Assert.ThrowsAsync<WorkflowAlreadyStartedException>(() => client.StartWorkflowAsync("Absent", [], options));
        await handle.DescribeAsync();
        await handle.TerminateAsync("bitti");
        await handle.GetResultAsync().ContinueWith(_ => { }, Ct); // sonucu long poll'la bekler

        Assert.True(recorder.Has("service_requests", ("service_name", "frontend"), ("operation", "StartWorkflowExecution"), ("namespace", ns)));
        Assert.True(recorder.Has("service_latency", ("operation", "DescribeWorkflowExecution"), ("namespace", ns)));
        Assert.True(recorder.Has("service_requests", ("operation", "PollWorkflowExecutionHistory"), ("namespace", ns)));
        Assert.True(recorder.Has("service_requests", ("operation", "GetSystemInfo"), ("namespace", "_unknown_")));
        // Kayıtlı olmayan ad etiket olmaz (uydurma adlar etiket sınırını dolduramaz); OperatorService Temporal gibi önekli.
        string bogus = $"bogus-{Guid.NewGuid():N}";
        await Assert.ThrowsAnyAsync<Exception>(() => Operator.CallAsync(client, "ListSearchAttributes", $$$"""{"namespace":"{{{bogus}}}"}"""));
        await Operator.CallAsync(client, "ListSearchAttributes", $$$"""{"namespace":"{{{ns}}}"}""");
        Assert.False(recorder.Has("service_requests", ("namespace", bogus)));
        Assert.True(recorder.Has("service_requests", ("operation", "OperatorListSearchAttributes"), ("namespace", "_unknown_")));
        Assert.True(recorder.Has("service_requests", ("operation", "OperatorListSearchAttributes"), ("namespace", ns)));
        // Zaten çalışan workflow: istemci hatası, Temporal'ın türüyle sayılır ama service_errors'a girmez.
        Assert.True(recorder.Has("service_error_with_type", ("operation", "StartWorkflowExecution"), ("namespace", ns),
            ("error_type", "serviceerror.WorkflowExecutionAlreadyStarted")));
        Assert.False(recorder.Has("service_errors", ("operation", "StartWorkflowExecution"), ("namespace", ns)));
        Assert.True(recorder.Has("persistence_requests", ("service_name", "history"), ("operation", "CreateWorkflowExecution"),
            ("namespace", "_unknown_")));
        // Süreler Temporal'ın OTel çıktısı gibi milisaniye, tam sayı histogram.
        Assert.All(recorder.Measurements.Where(m => m.Instrument.EndsWith("_latency", StringComparison.Ordinal)), m => Assert.Equal("ms", m.Unit));        AssertClientTaggedMetricsAreHighCardinality(recorder);
    }

    [Fact]
    public async Task Workflow_activity_and_task_metrics_use_temporal_names_and_tags()
    {
        await using var server = await TestServer.StartAsync();
        using var recorder = new Recorder(server.Services.GetRequiredService<SeyirMetrics>().Meter);
        string ns = $"flowmetrics-{Guid.NewGuid():N}";
        var client = await TemporalClient.ConnectAsync(new TemporalClientConnectOptions($"localhost:{server.Port}") { Namespace = ns });
        await Operator.RegisterNamespaceAsync(client, ns);
        const string queue = "flow-metrics";
        using var worker = new Temporalio.Worker.TemporalWorker(client, new Temporalio.Worker.TemporalWorkerOptions(queue)
            .AddWorkflow<ResumingWorkflow>().AddWorkflow<FailingActivityWorkflow>()
            .AddActivity(GreetingActivities.ResumeAsync).AddActivity(GreetingActivities.Charge));
        await worker.ExecuteAsync(async () =>
        {
            // İlk deneme düşer, ikinci başarır; diğerinde activity yeniden denenmeden başarısız olur.
            await client.ExecuteWorkflowAsync((ResumingWorkflow wf) => wf.RunAsync(), new WorkflowOptions($"resume-{Guid.NewGuid():N}", queue));
            await client.ExecuteWorkflowAsync((FailingActivityWorkflow wf) => wf.RunAsync(), new WorkflowOptions($"charge-{Guid.NewGuid():N}", queue));
        }, Ct);

        // taskqueue gerçek adı taşır (Temporal: metrics.breakdownByTaskQueue varsayılan açık).
        (string, string)[] Flow(string type) => [("namespace", ns), ("workflowType", type), ("taskqueue", queue)];
        Assert.True(recorder.Has("workflow_success", [.. Flow("ResumingWorkflow"), ("operation", "CompletionStats"), ("service_name", "history")]));
        Assert.True(recorder.Has("workflow_schedule_to_close_latency", Flow("ResumingWorkflow")));
        Assert.True(recorder.Has("activity_task_fail", Flow("ResumingWorkflow")));
        Assert.True(recorder.Has("activity_success", [.. Flow("ResumingWorkflow"), ("operation", "RespondActivityTaskCompleted")]));
        Assert.False(recorder.Has("activity_fail", Flow("ResumingWorkflow"))); // yeniden denenen hata son hata değil
        Assert.True(recorder.Has("activity_fail", Flow("FailingActivityWorkflow")));
        Assert.True(recorder.Has("activity_start_to_close_latency", Flow("ResumingWorkflow")));
        Assert.True(recorder.Has("activity_schedule_to_close_latency", Flow("ResumingWorkflow")));
        Assert.True(recorder.Has("task_schedule_to_start_latency", ("namespace", ns), ("task_type", "Workflow"), ("taskqueue", queue),
            ("operation", "RecordWorkflowTaskStarted")));
        Assert.True(recorder.Has("task_schedule_to_start_latency", ("namespace", ns), ("task_type", "Activity"), ("partition", "__normal__"),
            ("operation", "RecordActivityTaskStarted")));
        Assert.True(recorder.Has("activity_end_to_end_latency", Flow("ResumingWorkflow")));
        // Yeniden denenen activity bir kez başarı sayılır.
        Assert.Single(recorder.Measurements, m => m.Instrument == "activity_success" && Equals(m.Tags["workflowType"], "ResumingWorkflow"));        AssertClientTaggedMetricsAreHighCardinality(recorder);
    }

    [Theory]
    [InlineData(StatusCode.NotFound, false, "serviceerror.NotFound", true)]
    [InlineData(StatusCode.InvalidArgument, false, "serviceerror.InvalidArgument", true)]
    [InlineData(StatusCode.Unavailable, false, "serviceerror.Unavailable", false)]
    [InlineData(StatusCode.ResourceExhausted, false, "serviceerror.ResourceExhausted", true)]
    [InlineData(StatusCode.Cancelled, false, "serviceerror.Canceled", true)]
    public void Rpc_errors_map_to_temporal_error_types(StatusCode code, bool deadline, string type, bool expected) =>
        Assert.Equal((type, expected), TelemetryInterceptor.ErrorTypeOf(new Grpc.Core.RpcException(new Status(code, "x")), deadline));

    [Fact]
    public void Deadline_is_an_unexpected_error_and_plain_cancellation_is_expected()
    {
        Assert.Equal(("context.DeadlineExceeded", false), TelemetryInterceptor.ErrorTypeOf(new OperationCanceledException(), deadlinePassed: true));
        Assert.Equal(("context.Canceled", true), TelemetryInterceptor.ErrorTypeOf(new OperationCanceledException(), deadlinePassed: false));
        Assert.Equal(("serviceerror.Unknown", false), TelemetryInterceptor.ErrorTypeOf(new InvalidOperationException(), deadlinePassed: false));
    }

    private sealed class FakeJournal(Func<ValueTask> append) : IJournalStore
    {
        public ValueTask AppendAsync(JournalAppend a, CancellationToken ct) => append();

        public ValueTask<JournalPage> ReadAsync(JournalRead read, CancellationToken ct) => ValueTask.FromResult(new JournalPage([], JournalPageStatus.Complete, null));
    }

    [Fact]
    public async Task Store_calls_are_measured_and_only_unexpected_failures_count_as_persistence_errors()
    {
        using var metrics = NewMetrics();
        using var recorder = new Recorder(metrics.Meter);
        var append = new JournalAppend(new CellId(1), Guid.NewGuid(), Guid.NewGuid(), 1, 1, 0, 1, default);
        async ValueTask Run(Func<ValueTask> inner)
        {
            try
            {
                await new MeteredJournalStore(new FakeJournal(inner), metrics).AppendAsync(append, Ct);
            }
            catch (Exception ex) when (ex is not Xunit.Sdk.XunitException)
            {
            }
        }

        await Run(() => ValueTask.CompletedTask); // eşzamanlı
        await Run(async () => await Task.Yield()); // bekleyen
        await Run(() => ValueTask.FromException(new JournalConflictException("çakışma")));
        await Run(async () => { await Task.Yield(); throw new OperationCanceledException(); });
        await Run(async () => { await Task.Yield(); throw new IOException("disk"); });

        Assert.Equal(5, recorder.Measurements.Count(m => m.Instrument == "persistence_requests" && Equals(m.Tags["operation"], "AppendHistoryNodes")));
        Assert.True(recorder.Has("persistence_error_with_type", ("error_type", "JournalConflictException")));
        Assert.True(recorder.Has("persistence_error_with_type", ("error_type", "OperationCanceledException")));
        // Çakışma ve iptal beklenen hata: persistence_errors yalnızca disk hatasını sayar.
        Assert.Single(recorder.Measurements, m => m.Instrument == "persistence_errors");
    }

    [Fact]
    public void Queue_reads_are_observed_by_task_category_and_reason()
    {
        var reads = new Seyir.Core.Queues.QueueReadCounters();
        using var metrics = NewMetrics(reads);
        using var recorder = new Recorder(metrics.Meter);
        reads.Record(Seyir.Core.Queues.CellQueueKind.Alarm, Seyir.Core.Queues.QueueReadReason.NextAlarm, 1);
        reads.Record(Seyir.Core.Queues.CellQueueKind.Alarm, Seyir.Core.Queues.QueueReadReason.NextAlarm, 0);
        reads.Record(Seyir.Core.Queues.CellQueueKind.Dispatch, Seyir.Core.Queues.QueueReadReason.Notified, 3);
        recorder.Collect();

        long Value(string instrument, string category, string reason) => recorder.Measurements.Single(m => m.Instrument == instrument
            && Equals(m.Tags["task_category"], category) && Equals(m.Tags["reason"], reason)).Value;
        Assert.Equal(2, Value("seyir_queue_reads", "timer", "next_alarm"));
        Assert.Equal(1, Value("seyir_queue_reads_empty", "timer", "next_alarm"));
        Assert.Equal(1, Value("seyir_queue_read_tasks", "timer", "next_alarm"));
        Assert.Equal(3, Value("seyir_queue_read_tasks", "transfer", "notified"));
        Assert.True(recorder.Has("seyir_queue_reads", ("service_name", "history"), ("task_category", "transfer"), ("reason", "notified")));
        Assert.DoesNotContain(recorder.Measurements, m => m.Instrument == "seyir_queue_reads" && Equals(m.Tags["reason"], "forced"));
    }

    [Fact]
    public void Cell_ownership_maps_to_shard_counters_without_a_cell_label()
    {
        using var metrics = NewMetrics();
        using var recorder = new Recorder(metrics.Meter);
        metrics.RecordCellOwnership(7, "acquired");
        metrics.RecordCellOwnership(7, "lost");
        metrics.RecordCellOwnership(7, "renewal_failed");

        Assert.True(recorder.Has("sharditem_created_count"));
        Assert.True(recorder.Has("sharditem_removed_count"));
        Assert.True(recorder.Has("seyir_cell_lease_errors", ("event", "renewal_failed")));
        Assert.DoesNotContain(recorder.Measurements, m => m.Tags.ContainsKey("cell"));
    }

    [Fact]
    public async Task Otlp_export_is_off_without_an_endpoint_and_on_with_one()
    {
        await using (var off = await TestServer.StartAsync())
        {
            Assert.Null(off.Services.GetService<MeterProvider>());
        }
        await using (var on = await TestServer.StartAsync(TestServer.NewDatabasePath(), TestServer.FreePort(), deleteOnDispose: true,
            "--Seyir:Otlp:Endpoint=http://localhost:1"))
        {
            Assert.NotNull(on.Services.GetService<MeterProvider>());
        }
        await Assert.ThrowsAsync<InvalidOperationException>(() => TestServer.StartAsync(TestServer.NewDatabasePath(), TestServer.FreePort(),
            deleteOnDispose: true, "--Seyir:Otlp:Endpoint=yanlis"));
    }

    [Fact]
    public async Task Logs_are_exported_only_with_the_logs_endpoint_and_only_from_warning_up()
    {
        await using (var common = await TestServer.StartAsync(TestServer.NewDatabasePath(), TestServer.FreePort(), deleteOnDispose: true,
            "--Seyir:Otlp:Endpoint=http://localhost:1"))
        {
            Assert.DoesNotContain(common.Services.GetServices<Microsoft.Extensions.Logging.ILoggerProvider>(),
                p => p is OpenTelemetry.Logs.OpenTelemetryLoggerProvider);
        }
        await using var on = await TestServer.StartAsync(TestServer.NewDatabasePath(), TestServer.FreePort(), deleteOnDispose: true,
            "--OTEL_EXPORTER_OTLP_LOGS_ENDPOINT=http://localhost:1");
        Assert.Contains(on.Services.GetServices<Microsoft.Extensions.Logging.ILoggerProvider>(), p => p is OpenTelemetry.Logs.OpenTelemetryLoggerProvider);
        Assert.Null(on.Services.GetService<MeterProvider>()); // ortak adres yok: metrikler kapalı
        var rules = on.Services.GetRequiredService<Microsoft.Extensions.Options.IOptions<Microsoft.Extensions.Logging.LoggerFilterOptions>>().Value.Rules;
        var otlp = rules.Last(r => r.ProviderName == typeof(OpenTelemetry.Logs.OpenTelemetryLoggerProvider).FullName && r.CategoryName is null);
        Assert.Equal(Microsoft.Extensions.Logging.LogLevel.Warning, otlp.LogLevel);
    }
}
