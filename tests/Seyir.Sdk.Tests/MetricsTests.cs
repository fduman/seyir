using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using Temporalio.Client;
using Temporalio.Exceptions;

namespace Seyir.Sdk.Tests;

/// <summary>
/// Metrikler Temporal sunucusunun adları ve etiketleriyle çıkar (service_requests, service_latency,
/// service_error_with_type, persistence_*): Temporal için kurulmuş panolar aynı sorgularla çalışır. Sayımlar
/// süreç genelinde dinlenir; testin kendi namespace'iyle süzülür.
/// </summary>
public sealed class MetricsTests
{
    private sealed record Measurement(string Instrument, long Value, IReadOnlyDictionary<string, object?> Tags);

    [Fact]
    public async Task Rpc_and_persistence_metrics_use_temporal_names_and_tags()
    {
        var measurements = new ConcurrentQueue<Measurement>();
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, l) =>
        {
            if (instrument.Meter.Name == "Seyir")
            {
                l.EnableMeasurementEvents(instrument);
            }
        };
        listener.SetMeasurementEventCallback<long>((instrument, value, tags, _) =>
        {
            var copy = new Dictionary<string, object?>(StringComparer.Ordinal);
            foreach (var tag in tags)
            {
                copy[tag.Key] = tag.Value;
            }
            measurements.Enqueue(new Measurement(instrument.Name, value, copy));
        });
        listener.Start();

        await using var server = await TestServer.StartAsync();
        string ns = $"metrics-{Guid.NewGuid():N}";
        var client = await TemporalClient.ConnectAsync(new TemporalClientConnectOptions($"localhost:{server.Port}") { Namespace = ns });
        var options = new WorkflowOptions($"metrics-{Guid.NewGuid():N}", "metrics-queue");
        var handle = await client.StartWorkflowAsync("Absent", [], options);
        await Assert.ThrowsAsync<WorkflowAlreadyStartedException>(() => client.StartWorkflowAsync("Absent", [], options));
        await handle.DescribeAsync();

        bool Has(string instrument, params (string Key, string Value)[] tags) => measurements.Any(m => m.Instrument == instrument
            && tags.All(t => m.Tags.TryGetValue(t.Key, out var v) && Equals(v, t.Value)));

        Assert.True(Has("service_requests", ("service_name", "frontend"), ("operation", "StartWorkflowExecution"), ("namespace", ns)));
        Assert.True(Has("service_latency", ("operation", "DescribeWorkflowExecution"), ("namespace", ns)));
        // Zaten çalışan workflow: istemci hatası, türüyle sayılır ama service_errors'a girmez.
        Assert.True(Has("service_error_with_type", ("operation", "StartWorkflowExecution"), ("namespace", ns),
            ("error_type", "WorkflowExecutionAlreadyStarted")));
        Assert.False(Has("service_errors", ("operation", "StartWorkflowExecution"), ("namespace", ns)));
        Assert.True(Has("persistence_requests", ("service_name", "history"), ("operation", "CreateWorkflowExecution")));
        Assert.True(Has("persistence_latency", ("operation", "CreateWorkflowExecution")));
        Assert.True(Has("sharditem_created_count"));
    }
}
