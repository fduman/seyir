using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Seyir.Features.Diagnostics;
using Seyir.Server;

namespace Seyir.Sdk.Tests;

/// <summary>Ayrıntılı teşhis logu (<c>Seyir:Diagnostics:Log</c>): özet satırları, hata toplamı ve yavaş store çağrısı sınırı.</summary>
public sealed class DiagnosticsLogTests
{
    private sealed class ListLogger : ILogger<DiagnosticsLog>
    {
        public ConcurrentQueue<(int Id, string Text)> Lines { get; } = new();

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
            Lines.Enqueue((eventId.Id, formatter(state, exception)));

        public string[] Of(int id) => [.. Lines.Where(l => l.Id == id).Select(l => l.Text)];
    }

    private static KeyValuePair<string, object?> Tag(string key, string value) => new(key, value);

    [Fact]
    public async Task Each_sample_writes_the_load_the_costliest_store_calls_and_the_errors_by_type()
    {
        using var services = new ServiceCollection().AddMetrics().BuildServiceProvider();
        var factory = services.GetRequiredService<IMeterFactory>();
        var counters = new Core.NodeCounters();
        using var monitor = new NodeLoadMonitor(factory, counters: counters);
        var logger = new ListLogger();
        using var log = new DiagnosticsLog(logger, monitor, factory, new DiagnosticsLogOptions { SlowStoreCall = TimeSpan.FromMilliseconds(100) });
        await log.StartAsync(TestContext.Current.CancellationToken);

        var meter = factory.Create("Seyir");
        var store = meter.CreateHistogram<long>("persistence_latency");
        var rpcErrors = meter.CreateCounter<long>("service_error_with_type");
        for (int i = 0; i < 100; i++)
        {
            store.Record(2, Tag("operation", "GetWorkflowExecution"));
        }
        for (int i = 0; i < DiagnosticsLog.MaxSlowPerInterval + 5; i++)
        {
            store.Record(150, Tag("operation", "UpdateWorkflowExecution"));
        }
        rpcErrors.Add(7, Tag("operation", "StartWorkflowExecution"), Tag("error_type", "serviceerror.Unavailable"));
        counters.FlowCacheEvicted(3);

        monitor.Collect();

        Assert.Contains("cacheEvicted=3", Assert.Single(logger.Of(1601)), StringComparison.Ordinal);
        string calls = Assert.Single(logger.Of(1602));
        Assert.Contains("UpdateWorkflowExecution n=15 avg=150.0ms max=150ms, GetWorkflowExecution n=100 avg=2.0ms max=2ms", calls, StringComparison.Ordinal);
        Assert.Contains("slow calls: 15", calls, StringComparison.Ordinal);
        Assert.Contains("rpc/StartWorkflowExecution/serviceerror.Unavailable=7", Assert.Single(logger.Of(1603)), StringComparison.Ordinal);
        Assert.Equal(DiagnosticsLog.MaxSlowPerInterval, logger.Of(1604).Length); // fazlası yalnızca sayılır

        logger.Lines.Clear();
        monitor.Collect(); // boş aralık: yalnızca yük satırı
        Assert.Equal([1601], logger.Lines.Select(l => l.Id));

        await log.StopAsync(TestContext.Current.CancellationToken);
        logger.Lines.Clear();
        monitor.Collect();
        Assert.Empty(logger.Lines);
    }

    [Fact]
    public async Task The_setting_turns_on_the_log_with_timestamps_and_silences_grpc_status_lines()
    {
        string db = Path.Combine(Path.GetTempPath(), $"seyir-diag-{Guid.NewGuid():N}.db");
        try
        {
            string[] args = ["--Seyir:Port=17999", $"--Seyir:Sqlite:ConnectionString=Data Source={db}"];
            await using (var off = await SeyirHost.BuildAsync(args))
            {
                Assert.DoesNotContain(off.Services.GetServices<Microsoft.Extensions.Hosting.IHostedService>(), s => s is DiagnosticsLog);
            }
            await using var on = await SeyirHost.BuildAsync([.. args, "--Seyir:Diagnostics:Log=true", "--Seyir:Diagnostics:SlowStoreCall=00:00:00.250"]);
            Assert.Contains(on.Services.GetServices<Microsoft.Extensions.Hosting.IHostedService>(), s => s is DiagnosticsLog);
            Assert.Equal(TimeSpan.FromMilliseconds(250), on.Services.GetRequiredService<DiagnosticsLogOptions>().SlowStoreCall);
            var config = on.Services.GetRequiredService<IConfiguration>();
            Assert.Equal("Warning", config["Logging:LogLevel:Grpc"]);
            Assert.NotNull(config["Logging:Console:FormatterOptions:TimestampFormat"]);
            await Assert.ThrowsAsync<InvalidOperationException>(() => SeyirHost.BuildAsync([.. args, "--Seyir:Diagnostics:Log=yes"]));
        }
        finally
        {
            foreach (string file in Directory.GetFiles(Path.GetTempPath(), Path.GetFileName(db) + "*"))
            {
                File.Delete(file);
            }
        }
    }
}
