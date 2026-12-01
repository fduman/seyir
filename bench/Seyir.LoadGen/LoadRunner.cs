using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Globalization;

namespace Seyir.LoadGen;

/// <summary>
/// Açık döngü yük: i'inci workflow <c>t0 + i / Rate</c> anında başlatılır, öncekilerin bitmesi beklenmez. Uçtan uca
/// gecikme bu planlanan andan ölçülür (iş kendisi geç başladıysa gecikme de görünür; coordinated omission yok).
/// Uçuştaki iş <see cref="LoadOptions.MaxInFlight"/>'a ulaşırsa planlanan başlatma atlanır ve sayılır: sunucu yetişmiyor
/// demektir. Isınma süresinde planlanan işler rapora girmez.
/// </summary>
public sealed class LoadRunner
{
    private readonly LoadOptions _o;
    private readonly Func<string, Task> _iteration;
    private readonly LatencyRecorder _rec;
    private readonly Counter<long> _outcomes;
    private readonly ConcurrentDictionary<string, int> _errors = new(StringComparer.Ordinal);
    private readonly TaskCompletionSource _drained = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int _inFlight;
    private int _loadDone;
    private long _attempted, _started, _completed, _failed, _skipped;
    private long _completedInWindow;
    private long _windowStart, _windowEnd;

    public LoadRunner(LoadOptions o, Func<string, Task> iteration, LatencyRecorder rec, Meter meter)
    {
        _o = o;
        _iteration = iteration;
        _rec = rec;
        _outcomes = meter.CreateCounter<long>("seyir_loadgen.workflows", null, "Sonuçlanan workflow iterasyonları (outcome etiketiyle)");
        meter.CreateObservableGauge("seyir_loadgen.in_flight", () => Volatile.Read(ref _inFlight), null, "Bitmesi beklenen workflow'lar");
    }

    public async Task<LoadReport> RunAsync(CancellationToken ct)
    {
        var startedAt = DateTimeOffset.UtcNow;
        long t0 = Stopwatch.GetTimestamp();
        long freq = Stopwatch.Frequency;
        _windowStart = t0 + (long)(_o.Warmup.TotalSeconds * freq);
        _windowEnd = t0 + (long)(_o.Duration.TotalSeconds * freq);
        double ticksPerStart = freq / _o.Rate;

        using var progress = new Timer(_ => PrintProgress(t0), null, TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(5));
        for (long i = 0; !ct.IsCancellationRequested; i++)
        {
            long scheduled = t0 + (long)(i * ticksPerStart);
            if (scheduled >= _windowEnd)
            {
                break;
            }
            var wait = Stopwatch.GetElapsedTime(Stopwatch.GetTimestamp(), scheduled);
            if (wait > TimeSpan.FromMilliseconds(1))
            {
                try
                {
                    await Task.Delay(wait, ct);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }
            bool measured = scheduled >= _windowStart;
            if (measured)
            {
                _rec.Measuring = true;
            }
            Interlocked.Increment(ref _attempted);
            if (Volatile.Read(ref _inFlight) >= _o.MaxInFlight)
            {
                Interlocked.Increment(ref _skipped);
                _outcomes.Add(1, new KeyValuePair<string, object?>("outcome", "skipped"));
                continue;
            }
            Interlocked.Increment(ref _inFlight);
            _ = RunOneAsync($"{_o.RunId}-{_o.Scenario}-{i}", scheduled, measured);
        }

        long loadEnd = Stopwatch.GetTimestamp();
        Volatile.Write(ref _loadDone, 1);
        if (Volatile.Read(ref _inFlight) == 0)
        {
            _drained.TrySetResult();
        }
        await Task.WhenAny(_drained.Task, Task.Delay(_o.Drain, CancellationToken.None));
        _rec.Measuring = false;
        PrintProgress(t0);

        double window = Math.Max(0.001, (Math.Min(loadEnd, _windowEnd) - _windowStart) / (double)freq);
        return new LoadReport(
            _o.Scenario, _o.RunId, startedAt, _o.Address, _o.Rate, _o.Duration.TotalSeconds, _o.Warmup.TotalSeconds,
            Interlocked.Read(ref _attempted), Interlocked.Read(ref _started), Interlocked.Read(ref _completed),
            Interlocked.Read(ref _failed), Interlocked.Read(ref _skipped), Volatile.Read(ref _inFlight),
            Math.Round(window, 2), Math.Round(Interlocked.Read(ref _completedInWindow) / window, 2),
            _errors.ToDictionary(kv => kv.Key, kv => kv.Value, StringComparer.Ordinal), _rec.Summaries(), ScenarioSettings());
    }

    private async Task RunOneAsync(string id, long scheduled, bool measured)
    {
        try
        {
            Interlocked.Increment(ref _started);
            await _iteration(id);
            long now = Stopwatch.GetTimestamp();
            _rec.Record("workflow", Stopwatch.GetElapsedTime(scheduled, now), measured);
            Interlocked.Increment(ref _completed);
            if (now >= _windowStart && now < _windowEnd)
            {
                Interlocked.Increment(ref _completedInWindow);
            }
            _outcomes.Add(1, new KeyValuePair<string, object?>("outcome", "completed"));
        }
#pragma warning disable CA1031 // her hata sayılır; koşu sürmeli
        catch (Exception e)
#pragma warning restore CA1031
        {
            Interlocked.Increment(ref _failed);
            _errors.AddOrUpdate(Describe(e), 1, (_, n) => n + 1);
            _outcomes.Add(1, new KeyValuePair<string, object?>("outcome", "failed"));
        }
        finally
        {
            if (Interlocked.Decrement(ref _inFlight) == 0 && Volatile.Read(ref _loadDone) == 1)
            {
                _drained.TrySetResult();
            }
        }
    }

    private static string Describe(Exception e)
    {
        var inner = e is Temporalio.Exceptions.WorkflowFailedException { InnerException: { } cause } ? cause : e;
        return inner is Temporalio.Exceptions.RpcException rpc ? $"Rpc.{rpc.Code}" : inner.GetType().Name;
    }

    private void PrintProgress(long t0)
    {
        Console.WriteLine(string.Create(CultureInfo.InvariantCulture,
            $"[{Stopwatch.GetElapsedTime(t0).TotalSeconds,6:F0}s] başlatılan {Interlocked.Read(ref _started)}, biten {Interlocked.Read(ref _completed)}, hata {Interlocked.Read(ref _failed)}, atlanan {Interlocked.Read(ref _skipped)}, uçuşta {Volatile.Read(ref _inFlight)}"));
    }

    private Dictionary<string, string> ScenarioSettings() => new(StringComparer.Ordinal)
    {
        ["PayloadBytes"] = _o.PayloadBytes.ToString(CultureInfo.InvariantCulture),
        ["MaxInFlight"] = _o.MaxInFlight.ToString(CultureInfo.InvariantCulture),
        ["Timer"] = _o.Timer.ToString(),
        ["Signals"] = _o.Signals.ToString(CultureInfo.InvariantCulture),
        ["Children"] = _o.Children.ToString(CultureInfo.InvariantCulture),
        ["Activities"] = _o.Activities.ToString(CultureInfo.InvariantCulture),
        ["ContinueAsNewEvery"] = _o.ContinueAsNewEvery.ToString(CultureInfo.InvariantCulture),
        ["Heartbeats"] = _o.Heartbeats.ToString(CultureInfo.InvariantCulture),
        ["HeartbeatInterval"] = _o.HeartbeatInterval.ToString(),
        ["Updates"] = _o.Updates.ToString(CultureInfo.InvariantCulture),
    };
}

/// <summary>Koşu sonucu. Gecikmeler milisaniye; <c>workflow</c> uçtan uca (planlanan başlatmadan sonuca).</summary>
public sealed record LoadReport(
    string Scenario,
    string RunId,
    DateTimeOffset StartedAt,
    string Address,
    double OfferedRate,
    double DurationSeconds,
    double WarmupSeconds,
    long Attempted,
    long Started,
    long Completed,
    long Failed,
    long Skipped,
    long Incomplete,
    double WindowSeconds,
    double CompletedPerSecond,
    IReadOnlyDictionary<string, int> Errors,
    IReadOnlyDictionary<string, LatencySummary> Latency,
    IReadOnlyDictionary<string, string> Settings);
