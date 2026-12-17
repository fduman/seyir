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
// Dispose edilmez: işleyici süreç kapanırken de çağrılabilir, o sırada Cancel hata atmasın.
var stopLoad = new CancellationTokenSource();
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
var namespaces = options.NamespaceList;
var connect = new TemporalClientConnectOptions(options.Address) { Namespace = namespaces[0] };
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
// Karışık namespace: aynı bağlantı üzerinde namespace başına bir istemci.
var clients = namespaces.Select(ns => ns == client.Options.Namespace ? client : new TemporalClient(client.Connection, WithNamespace(client.Options, ns)))
    .ToList();
Console.WriteLine(string.Create(CultureInfo.InvariantCulture,
    $"{options.Address} / {string.Join(",", namespaces)} / {options.EffectiveTaskQueue}: {options.Scenario}, mod {options.Mode}, hız {string.Join(",", options.RateSteps)}/sn, basamak {options.Duration} (ısınma {options.Warmup})"));
if (options.MixedNamespaces && options.Mode != "verify")
{
    await RegisterNamespacesAsync(client, namespaces, options.Retention);
}
if (Scenarios.IsNexus(options.Scenario) && options.Mode != "verify")
{
    foreach (var c in clients)
    {
        await LoadNexus.RegisterAsync(c, options.EffectiveTaskQueue);
    }
}

var recorder = new LatencyRecorder(meter, options.Scenario);
using var stopWorker = new CancellationTokenSource();
List<TemporalWorker> workers = options.Mode is "load" or "verify" ? [] : clients.Select(c => new TemporalWorker(c, Scenarios.WorkerOptions(options))).ToList();
if (workers.Count > 0)
{
    LoadActivities.Recorder = recorder;
}
var workerRuns = workers.Select(w => w.ExecuteAsync(stopWorker.Token)).ToList();
// Herhangi bir worker durursa (hata ya da beklenmedik çıkış) yük durur; worker'sız modda bu görev bitmez.
var workerRun = workerRuns.Count == 0 ? Task.Delay(Timeout.Infinite, stopWorker.Token) : Task.WhenAny(workerRuns).Unwrap();

int exitCode = 0;
if (options.Mode == "verify")
{
    exitCode = await Verifier.RunAsync(clients, options);
}
else if (options.Mode == "worker")
{
    // Worker ölümcül hatayla durursa süreç asılı kalmasın: Ctrl+C ile ya da worker'ın kendisiyle biter.
    await Task.WhenAny(workerRun, Task.Delay(Timeout.Infinite, stopLoad.Token));
}
else
{
    var outcomes = meter.CreateCounter<long>("seyir_loadgen.workflows", null, "Sonuçlanan workflow iterasyonları (outcome, scenario)");
    LoadRunner? current = null;
    // ReSharper disable once AccessToModifiedClosure // ölçer her okumada o anki basamağı görmeli
    meter.CreateObservableGauge("seyir_loadgen.in_flight", () => current?.InFlight ?? 0, null, "Bitmesi beklenen workflow'lar");
    var iterations = clients.Select(c => (c.Options.Namespace, Scenarios.Iteration(c, options, recorder))).ToList();
    var reports = new List<LoadReport>();
    for (int step = 0; step < options.RateSteps.Count && !stopLoad.IsCancellationRequested; step++)
    {
        current = new LoadRunner(options, options.RateSteps[step], iterations, recorder, outcomes);
        var run = current.RunAsync(step, stopLoad.Token);
        if (await Task.WhenAny(run, workerRun) != run)
        {
            // Worker bitti (hata ya da beklenmedik çıkış): yükü worker'sız sürdürmek ölçümü anlamsızlaştırır.
            await stopLoad.CancelAsync();
            Console.Error.WriteLine($"Worker durdu: {workerRun.Exception?.GetBaseException().Message ?? "beklenmedik çıkış"}");
            exitCode = 2;
        }
        var report = await run;
        reports.Add(report);
        if (report.Incomplete > 0 && step + 1 < options.RateSteps.Count)
        {
            // Doyma noktası bulundu. Bitmeyen işler sürerken sonraki basamak hem onların yüküyle hem de onların
            // geç gelen örnekleriyle ölçülürdü.
            Console.WriteLine($"{report.OfferedRate}/sn basamağında {report.Incomplete} iş bitmedi; tarama burada duruyor.");
            break;
        }
    }

    // Rapor her zaman basamak listesi (tek basamakta da).
    var json = JsonSerializer.Serialize(reports, new JsonSerializerOptions { WriteIndented = true });
    Console.WriteLine(json);
    if (!string.IsNullOrEmpty(options.Output))
    {
        await File.WriteAllTextAsync(options.Output, json);
    }
    // Tek hız: herhangi bir sorun 1. Tarama: doyma (bitmeyen, atlanan) beklenen sonuçtur; yalnızca hata 1.
    if (exitCode == 0)
    {
        exitCode = options.RateSteps.Count == 1
            ? reports.Any(r => UnexpectedFailed(r) > 0 || r.Incomplete > 0 || r.Skipped > 0) ? 1 : 0
            : reports.Any(r => UnexpectedFailed(r) > 0) ? 1 : 0;
    }
}

await stopWorker.CancelAsync();
try
{
    await Task.WhenAll(workerRuns);
}
catch (OperationCanceledException)
{
}
#pragma warning disable CA1031 // worker hatası bildirilir, rapor zaten yazıldı
catch (Exception e)
#pragma warning restore CA1031
{
    Console.Error.WriteLine($"Worker hatası: {e.GetBaseException().Message}");
    exitCode = exitCode == 0 ? 2 : exitCode;
}
foreach (var w in workers)
{
    w.Dispose();
}
return exitCode;

// Enjekte edilen kalıcı hatalar (FailureInjection) beklenen sonuçtur.
static long UnexpectedFailed(LoadReport r) => r.Failed - r.Errors.GetValueOrDefault(FailureInjection.ErrorType);

static TemporalClientOptions WithNamespace(TemporalClientOptions options, string ns)
{
    var copy = (TemporalClientOptions)options.Clone();
    copy.Namespace = ns;
    return copy;
}

// Karışık namespace koşusunun namespace'lerini kaydeder (zaten kayıtlıysa dokunmaz; saklama süresi --Retention).
static async Task RegisterNamespacesAsync(TemporalClient client, IReadOnlyList<string> namespaces, TimeSpan retention)
{
    foreach (var ns in namespaces)
    {
        try
        {
            await client.Connection.WorkflowService.RegisterNamespaceAsync(new Temporalio.Api.WorkflowService.V1.RegisterNamespaceRequest
            {
                Namespace = ns,
                WorkflowExecutionRetentionPeriod = Google.Protobuf.WellKnownTypes.Duration.FromTimeSpan(retention),
            });
            Console.WriteLine($"namespace {ns} kaydedildi");
        }
        catch (Temporalio.Exceptions.RpcException e) when (e.Code == Temporalio.Exceptions.RpcException.StatusCode.AlreadyExists)
        {
        }
    }
}
