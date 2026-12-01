using System.Diagnostics.Metrics;
using System.Globalization;
using System.Text.Json;
using Microsoft.Extensions.Configuration;
using OpenTelemetry;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;
using Seyir.LoadGen;
using Temporalio.Client;
using Temporalio.Worker;

// Seyir (ya da Temporal) sunucusuna açık döngü yük. Ayarlar: --Anahtar=değer ya da LOADGEN_Anahtar ortam değişkeni
// (bkz. LoadOptions). Örnek: dotnet run -c Release --project bench/Seyir.LoadGen -- --Scenario=activity --Rate=200
var config = new ConfigurationBuilder().AddEnvironmentVariables("LOADGEN_").AddCommandLine(args).Build();
var options = config.Get<LoadOptions>() ?? new LoadOptions();
options.Validate();

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    cts.Cancel();
};

using var meter = new Meter("Seyir.LoadGen");
using var meters = string.IsNullOrEmpty(options.OtlpEndpoint)
    ? null
    : Sdk.CreateMeterProviderBuilder()
        .ConfigureResource(r => r.AddService("seyir-loadgen"))
        .AddMeter(meter.Name)
        .AddOtlpExporter((exporter, reader) =>
        {
            exporter.Endpoint = new Uri(options.OtlpEndpoint);
            reader.PeriodicExportingMetricReaderOptions.ExportIntervalMilliseconds = 5_000;
        })
        .Build();

var client = await TemporalClient.ConnectAsync(new TemporalClientConnectOptions(options.Address) { Namespace = options.Namespace });
Console.WriteLine(string.Create(CultureInfo.InvariantCulture,
    $"{options.Address} / {options.Namespace} / {options.EffectiveTaskQueue}: {options.Scenario}, mod {options.Mode}, {options.Rate}/sn, {options.Duration} (ısınma {options.Warmup})"));

if (options.Mode == "worker")
{
    using var worker = new TemporalWorker(client, Scenarios.WorkerOptions(options));
    try
    {
        await worker.ExecuteAsync(cts.Token);
    }
    catch (OperationCanceledException)
    {
    }
    return 0;
}

var recorder = new LatencyRecorder(meter, options.Scenario);
var runner = new LoadRunner(options, Scenarios.Iteration(client, options, recorder), recorder, meter);
LoadReport report;
if (options.Mode == "both")
{
    using var worker = new TemporalWorker(client, Scenarios.WorkerOptions(options));
    report = await worker.ExecuteAsync(() => runner.RunAsync(cts.Token), cts.Token);
}
else
{
    report = await runner.RunAsync(cts.Token);
}

var json = JsonSerializer.Serialize(report, new JsonSerializerOptions { WriteIndented = true });
Console.WriteLine(json);
if (!string.IsNullOrEmpty(options.Output))
{
    await File.WriteAllTextAsync(options.Output, json);
}
return report.Failed > 0 || report.Incomplete > 0 ? 1 : 0;
