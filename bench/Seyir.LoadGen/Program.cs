using System.Diagnostics.Metrics;
using System.Globalization;
using System.Text.Json;
using Microsoft.Extensions.Configuration;
using OpenTelemetry;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;
using Seyir.LoadGen;
using Temporalio.Client;
using Temporalio.Runtime;
using Temporalio.Worker;

// Seyir (ya da Temporal) sunucusuna açık döngü yük. Ayarlar: --Anahtar=değer ya da LOADGEN_Anahtar ortam değişkeni
// (bkz. LoadOptions). Örnek: dotnet run -c Release --project bench/Seyir.LoadGen -- --Scenario=activity --Rate=200
var config = new ConfigurationBuilder().AddEnvironmentVariables("LOADGEN_").AddCommandLine(args).Build();
var options = config.Get<LoadOptions>() ?? new LoadOptions();
options.Validate();

// İlk Ctrl+C yükü durdurur (uçuştakiler drain süresince beklenir, rapor yazılır); ikincisi hemen çıkar.
using var stopLoad = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) =>
{
    if (stopLoad.IsCancellationRequested)
    {
        return; // ikinci Ctrl+C: süreç sonlanır
    }
    e.Cancel = true;
    stopLoad.Cancel();
    Console.WriteLine("Yük durduruluyor; uçuştakiler bekleniyor (hemen çıkmak için yeniden Ctrl+C).");
};

using var meter = new Meter("Seyir.LoadGen");
string? otlp = string.IsNullOrEmpty(options.OtlpEndpoint) ? null : options.OtlpEndpoint;
using var meters = otlp is null
    ? null
    : Sdk.CreateMeterProviderBuilder()
        .ConfigureResource(r => r.AddService("seyir-loadgen"))
        .AddMeter(meter.Name)
        // Varsayılan kovalar 10 sn'de biter; doygunlukta uçtan uca süre dakikalara çıkar.
        .AddView("seyir_loadgen.latency", new ExplicitBucketHistogramConfiguration
        {
            Boundaries = [1, 2, 5, 10, 20, 50, 100, 200, 500, 1_000, 2_000, 5_000, 10_000, 20_000, 60_000, 120_000, 300_000],
        })
        .AddOtlpExporter((exporter, reader) =>
        {
            exporter.Endpoint = new Uri(otlp);
            reader.PeriodicExportingMetricReaderOptions.ExportIntervalMilliseconds = 5_000;
        })
        .Build();

// SDK'nın kendi metrikleri (workflow/activity task schedule-to-start, poll, sticky önbelleği) aynı OTLP adresine,
// SDK'nın yerleşik dışa aktarıcısıyla.
var connect = new TemporalClientConnectOptions(options.Address) { Namespace = options.Namespace };
if (otlp is not null)
{
    connect.Runtime = new TemporalRuntime(new TemporalRuntimeOptions
    {
        Telemetry = new TelemetryOptions
        {
            Metrics = new MetricsOptions(new OpenTelemetryOptions(new Uri(otlp)) { MetricsExportInterval = TimeSpan.FromSeconds(5) }),
        },
    });
}
var client = await TemporalClient.ConnectAsync(connect);
Console.WriteLine(string.Create(CultureInfo.InvariantCulture,
    $"{options.Address} / {options.Namespace} / {options.EffectiveTaskQueue}: {options.Scenario}, mod {options.Mode}, hız {string.Join(",", options.RateSteps)}/sn, basamak {options.Duration} (ısınma {options.Warmup})"));

var recorder = new LatencyRecorder(meter, options.Scenario);
using var stopWorker = new CancellationTokenSource();
using var worker = options.Mode == "load" ? null : new TemporalWorker(client, Scenarios.WorkerOptions(options));
if (worker is not null)
{
    LoadActivities.Recorder = recorder;
}
var workerRun = worker?.ExecuteAsync(stopWorker.Token) ?? Task.CompletedTask;

int exitCode = 0;
if (options.Mode == "worker")
{
    try
    {
        await Task.Delay(Timeout.Infinite, stopLoad.Token);
    }
    catch (OperationCanceledException)
    {
    }
}
else
{
    var outcomes = meter.CreateCounter<long>("seyir_loadgen.workflows", null, "Sonuçlanan workflow iterasyonları (outcome, scenario)");
    LoadRunner? current = null;
    meter.CreateObservableGauge("seyir_loadgen.in_flight", () => current?.InFlight ?? 0, null, "Bitmesi beklenen workflow'lar");
    var iteration = Scenarios.Iteration(client, options, recorder);
    var reports = new List<LoadReport>();
    for (int step = 0; step < options.RateSteps.Count && !stopLoad.IsCancellationRequested; step++)
    {
        current = new LoadRunner(options, options.RateSteps[step], iteration, recorder, outcomes);
        reports.Add(await current.RunAsync(step, stopLoad.Token));
    }

    var json = JsonSerializer.Serialize<object>(reports.Count == 1 ? reports[0] : reports, new JsonSerializerOptions { WriteIndented = true });
    Console.WriteLine(json);
    if (!string.IsNullOrEmpty(options.Output))
    {
        await File.WriteAllTextAsync(options.Output, json);
    }
    exitCode = reports.Any(r => r.Failed > 0 || r.Incomplete > 0 || r.Skipped > 0) ? 1 : 0;
}

await stopWorker.CancelAsync();
try
{
    await workerRun;
}
catch (OperationCanceledException)
{
}
return exitCode;
