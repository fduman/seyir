using System.Collections.Concurrent;
using System.Diagnostics.Metrics;

namespace Seyir.LoadGen;

/// <summary>
/// İşlem gecikmeleri: rapor için kesin yüzdelikler (bütün örnekler bellekte, koşu sonunda sıralanır) ve canlı izleme
/// için OTLP histogramı (<c>seyir_loadgen.latency</c>, ms, <c>op</c> etiketiyle). Isınma süresindeki örnekler rapora
/// girmez ama metriklere girer.
/// </summary>
public sealed class LatencyRecorder(Meter meter, string scenario)
{
    private readonly ConcurrentDictionary<string, ConcurrentBag<double>> _samples = new(StringComparer.Ordinal);
    private readonly Histogram<double> _latency = meter.CreateHistogram<double>("seyir_loadgen.latency", "ms", "İstemci tarafı işlem gecikmesi");

    // Teşhis: SEYIR_LOADGEN_RAW=<yol> verilirse her örnek (başlangıç unix ms, op, ms, ölçülen mi) CSV'ye eklenir.
    private static readonly string? RawPath = Environment.GetEnvironmentVariable("SEYIR_LOADGEN_RAW");
    private readonly ConcurrentQueue<(double StartUnixMs, string Op, double Ms, bool Measured)> _raw = new();

    /// <summary>false iken (ısınma) örnekler rapora yazılmaz.</summary>
    public bool Measuring { get; set; }

    /// <param name="measured">Örneğin rapora girip girmeyeceği; verilmezse <see cref="Measuring"/>.</param>
    public void Record(string op, TimeSpan elapsed, bool? measured = null)
    {
        double ms = elapsed.TotalMilliseconds;
        if (RawPath is not null)
        {
            _raw.Enqueue((DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() - ms, op, ms, measured ?? Measuring));
        }
        _latency.Record(ms, new KeyValuePair<string, object?>("op", op), new KeyValuePair<string, object?>("scenario", scenario));
        if (measured ?? Measuring)
        {
            _samples.GetOrAdd(op, _ => []).Add(ms);
        }
    }

    /// <summary>
    /// Yalnızca ham döküme (SEYIR_LOADGEN_RAW) zaman damgalı bir olay yazar (ör. <c>error.Rpc.Unavailable</c>); rapora ve
    /// metriklere girmez. Rolling deploy ölçümünde hataların ne zaman olduğunu görmek için.
    /// </summary>
    public void RecordEvent(string op)
    {
        if (RawPath is not null)
        {
            _raw.Enqueue((DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), op, 0, Measuring));
        }
    }

    /// <summary>Biriken örneklerin özeti; örnekler silinir (sonraki basamak boş başlar).</summary>
    public IReadOnlyDictionary<string, LatencySummary> TakeSummaries()
    {
        if (RawPath is not null)
        {
            bool header = !File.Exists(RawPath);
            using var w = new StreamWriter(RawPath, append: true);
            if (header)
            {
                w.WriteLine("start_unix_ms,op,ms,measured");
            }
            while (_raw.TryDequeue(out var r))
            {
                w.WriteLine(string.Create(System.Globalization.CultureInfo.InvariantCulture, $"{r.StartUnixMs:F3},{r.Op},{r.Ms:F3},{(r.Measured ? 1 : 0)}"));
            }
        }
        var result = new SortedDictionary<string, LatencySummary>(StringComparer.Ordinal);
        foreach (var op in _samples.Keys)
        {
            if (_samples.TryRemove(op, out var bag))
            {
                result[op] = LatencySummary.Of(bag);
            }
        }
        return result;
    }
}

/// <summary>Milisaniye cinsinden.</summary>
public sealed record LatencySummary(int Count, double Mean, double P50, double P90, double P95, double P99, double P999, double Max)
{
    public static LatencySummary Of(IEnumerable<double> samples)
    {
        var sorted = samples.ToArray();
        Array.Sort(sorted);
        if (sorted.Length == 0)
        {
            return new LatencySummary(0, 0, 0, 0, 0, 0, 0, 0);
        }
        double At(double q) => sorted[Math.Min(sorted.Length - 1, (int)Math.Ceiling(q * sorted.Length) - 1)];
        return new LatencySummary(sorted.Length, Math.Round(sorted.Average(), 2), R(At(0.50)), R(At(0.90)), R(At(0.95)), R(At(0.99)),
            R(At(0.999)), R(sorted[^1]));
    }

    private static double R(double v) => Math.Round(v, 2);
}
