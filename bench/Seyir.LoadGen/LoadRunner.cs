using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Globalization;
using System.Runtime.InteropServices;

namespace Seyir.LoadGen;

/// <summary>
/// Açık döngü yük, tek hızda: i'inci workflow <c>t0 + i / rate</c> anında başlatılır, öncekilerin bitmesi beklenmez.
/// Uçtan uca gecikme bu planlanan andan ölçülür (iş kendisi geç başladıysa gecikme de görünür; coordinated omission
/// yok). Planlanan an ile işin gerçekten yola çıktığı an arasındaki fark <c>schedule_lag</c>'dır: büyürse yük
/// üreticisinin kendisi yetişmiyordur. Uçuştaki iş <see cref="LoadOptions.MaxInFlight"/>'a ulaşırsa planlanan başlatma
/// atlanır ve sayılır. Isınma süresinde planlanan işler rapora girmez.
/// </summary>
public sealed class LoadRunner
{
    private readonly LoadOptions _o;
    private readonly double _rate;
    private readonly Func<string, bool, Task> _iteration;
    private readonly LatencyRecorder _rec;
    private readonly Counter<long> _outcomes;
    private readonly KeyValuePair<string, object?> _scenarioTag;
    private readonly ConcurrentDictionary<string, int> _errors = new(StringComparer.Ordinal);
    private readonly TaskCompletionSource _drained = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int _inFlight;
    private int _loadDone;
    private long _attempted, _started, _completed, _failed, _skipped;
    private long _completedInWindow, _failedInWindow, _attemptedInWindow;
    private long _windowStart, _windowEnd;

    public LoadRunner(LoadOptions o, double rate, Func<string, bool, Task> iteration, LatencyRecorder rec, Counter<long> outcomes)
    {
        _o = o;
        _rate = rate;
        _iteration = iteration;
        _rec = rec;
        _outcomes = outcomes;
        _scenarioTag = new KeyValuePair<string, object?>("scenario", o.Scenario);
    }

    public int InFlight => Volatile.Read(ref _inFlight);

    public async Task<LoadReport> RunAsync(int step, CancellationToken ct)
    {
        var startedAt = DateTimeOffset.UtcNow;
        long t0 = Stopwatch.GetTimestamp();
        long freq = Stopwatch.Frequency;
        _windowStart = t0 + (long)(_o.Warmup.TotalSeconds * freq);
        _windowEnd = t0 + (long)(_o.Duration.TotalSeconds * freq);
        double ticksPerStart = freq / _rate;

        using var progress = new Timer(_ => PrintProgress(t0), null, TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(5));
        for (long i = 0; !ct.IsCancellationRequested; i++)
        {
            long scheduled = t0 + (long)(i * ticksPerStart);
            if (scheduled >= _windowEnd)
            {
                break;
            }
            var wait = Stopwatch.GetElapsedTime(Stopwatch.GetTimestamp(), scheduled);
            if (wait > TimeSpan.Zero)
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
            Interlocked.Increment(ref _attempted);
            if (measured)
            {
                _rec.Measuring = true; // worker tarafı örnekleri (activity schedule-to-start) pencereye göre
                Interlocked.Increment(ref _attemptedInWindow);
            }
            if (Volatile.Read(ref _inFlight) >= _o.MaxInFlight)
            {
                Interlocked.Increment(ref _skipped);
                _outcomes.Add(1, new KeyValuePair<string, object?>("outcome", "skipped"), _scenarioTag);
                continue;
            }
            Interlocked.Increment(ref _inFlight);
            string id = $"{_o.RunId}-{step}-{_o.Scenario}-{i}";
            // Başlatma (SDK'nın ifade çözümlemesi ve payload dönüşümü dahil) planlayıcıyı bekletmesin.
            _ = Task.Run(() => RunOneAsync(id, scheduled, measured), CancellationToken.None);
        }

        long loadEnd = Stopwatch.GetTimestamp();
        Interlocked.Exchange(ref _loadDone, 1);
        if (Volatile.Read(ref _inFlight) == 0)
        {
            _drained.TrySetResult();
        }
        try
        {
            // Ctrl+C ile durdurulsa da uçuştakiler drain süresince beklenir (ikinci Ctrl+C süreci sonlandırır).
            await _drained.Task.WaitAsync(_o.Drain, CancellationToken.None);
        }
        catch (TimeoutException)
        {
            // Bitmeyenler Incomplete olarak raporlanır.
        }
        _rec.Measuring = false;
        PrintProgress(t0);

        double window = Math.Max(0.001, (Math.Min(loadEnd, _windowEnd) - _windowStart) / (double)freq);
        long attemptedInWindow = Interlocked.Read(ref _attemptedInWindow);
        long incomplete = Volatile.Read(ref _inFlight);
        long skipped = Interlocked.Read(ref _skipped);
        return new LoadReport(
            _o.Scenario, _o.RunId, step, _o.Label, startedAt, _o.Address, _rate, _o.Duration.TotalSeconds, _o.Warmup.TotalSeconds,
            Interlocked.Read(ref _attempted), Interlocked.Read(ref _started), Interlocked.Read(ref _completed),
            Interlocked.Read(ref _failed), skipped, incomplete,
            Math.Round(window, 2), Math.Round(Interlocked.Read(ref _completedInWindow) / window, 2),
            attemptedInWindow == 0 ? 0 : Math.Round((double)Interlocked.Read(ref _failedInWindow) / attemptedInWindow, 4),
            // Bitmeyen, atlanan ya da hata veren iş örneğe girmez: yüzdelikler o durumda alt sınırdır.
            LatencyIsLowerBound: incomplete > 0 || skipped > 0 || Interlocked.Read(ref _failed) > 0,
            _errors.ToDictionary(kv => kv.Key, kv => kv.Value, StringComparer.Ordinal), _rec.TakeSummaries(), Settings(), EnvironmentInfo());
    }

    private async Task RunOneAsync(string id, long scheduled, bool measured)
    {
        try
        {
            var lag = Stopwatch.GetElapsedTime(scheduled);
            _rec.Record("schedule_lag", lag < TimeSpan.Zero ? TimeSpan.Zero : lag, measured);
            Interlocked.Increment(ref _started);
            await _iteration(id, measured);
            long now = Stopwatch.GetTimestamp();
            _rec.Record("workflow", Stopwatch.GetElapsedTime(scheduled, now), measured);
            Interlocked.Increment(ref _completed);
            if (now >= _windowStart && now < _windowEnd)
            {
                Interlocked.Increment(ref _completedInWindow);
            }
            _outcomes.Add(1, new KeyValuePair<string, object?>("outcome", "completed"), _scenarioTag);
        }
#pragma warning disable CA1031 // her hata sayılır; koşu sürmeli
        catch (Exception e)
#pragma warning restore CA1031
        {
            Interlocked.Increment(ref _failed);
            if (measured)
            {
                Interlocked.Increment(ref _failedInWindow);
            }
            string error = Describe(e);
            _errors.AddOrUpdate(error, 1, (_, n) => n + 1);
            _rec.RecordEvent("error." + error);
            _outcomes.Add(1, new KeyValuePair<string, object?>("outcome", "failed"), _scenarioTag);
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
            $"[{_rate}/sn {Stopwatch.GetElapsedTime(t0).TotalSeconds,5:F0}s] başlatılan {Interlocked.Read(ref _started)}, biten {Interlocked.Read(ref _completed)}, hata {Interlocked.Read(ref _failed)}, atlanan {Interlocked.Read(ref _skipped)}, uçuşta {Volatile.Read(ref _inFlight)}"));
    }

    private Dictionary<string, string> Settings()
    {
        static string Of(int? v) => v?.ToString(CultureInfo.InvariantCulture) ?? "sdk";
        return new(StringComparer.Ordinal)
        {
            ["Mode"] = _o.Mode,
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
            ["WorkflowPollers"] = Of(_o.WorkflowPollers),
            ["ActivityPollers"] = Of(_o.ActivityPollers),
            ["StickyPollRatio"] = _o.StickyPollRatio?.ToString(CultureInfo.InvariantCulture) ?? "sdk",
            ["PollerAutoscaling"] = _o.PollerAutoscaling ? "true" : "false",
            ["MaxConcurrentWorkflowTasks"] = Of(_o.MaxConcurrentWorkflowTasks),
            ["MaxConcurrentActivities"] = Of(_o.MaxConcurrentActivities),
        };
    }

    private static Dictionary<string, string> EnvironmentInfo() => new(StringComparer.Ordinal)
    {
        ["ProcessorCount"] = Environment.ProcessorCount.ToString(CultureInfo.InvariantCulture),
        ["Os"] = RuntimeInformation.OSDescription,
        ["Runtime"] = RuntimeInformation.FrameworkDescription,
        ["TemporalSdk"] = typeof(Temporalio.Client.TemporalClient).Assembly.GetName().Version?.ToString() ?? "?",
    };
}

/// <summary>
/// Bir hız basamağının sonucu. Gecikmeler milisaniye; <c>workflow</c> uçtan uca (planlanan başlatmadan sonuca),
/// <c>schedule_lag</c> yük üreticisinin gecikmesi, <c>activity_schedule_to_start</c> sunucu saatiyle activity'nin
/// planlanmasından worker'a verilmesine (worker aynı süreçteyse).
/// </summary>
public sealed record LoadReport(
    string Scenario,
    string RunId,
    int Step,
    string? Label,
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
    double ErrorRate,
    bool LatencyIsLowerBound,
    IReadOnlyDictionary<string, int> Errors,
    IReadOnlyDictionary<string, LatencySummary> Latency,
    IReadOnlyDictionary<string, string> Settings,
    IReadOnlyDictionary<string, string> Environment);
