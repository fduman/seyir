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
/// atlanır ve sayılır. Isınma süresinde planlanan işler rapora girmez. Birden çok namespace verilirse (karışık namespace)
/// i'inci iş <c>i mod n</c>'inci namespace'in iterasyonuyla, <c>i / n</c> sıralı ID'yle başlar: her namespace'te aynı ID'ler.
/// </summary>
public sealed class LoadRunner
{
    private readonly LoadOptions _o;
    private readonly double _rate;
    private readonly IReadOnlyList<(string Namespace, Func<string, bool, Task> Iteration)> _iterations;
    private readonly long[] _nsAttempted, _nsCompleted, _nsFailed;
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

    public LoadRunner(LoadOptions o, double rate, IReadOnlyList<(string Namespace, Func<string, bool, Task> Iteration)> iterations,
        LatencyRecorder rec, Counter<long> outcomes)
    {
        _o = o;
        _rate = rate;
        _iterations = iterations;
        _nsAttempted = new long[iterations.Count];
        _nsCompleted = new long[iterations.Count];
        _nsFailed = new long[iterations.Count];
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
            int nsIndex = (int)(i % _iterations.Count);
            Interlocked.Increment(ref _attempted);
            Interlocked.Increment(ref _nsAttempted[nsIndex]);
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
            string id = $"{_o.RunId}-{step}-{_o.Scenario}-{i / _iterations.Count}";
            // Başlatma (SDK'nın ifade çözümlemesi ve payload dönüşümü dahil) planlayıcıyı bekletmesin.
            _ = Task.Run(() => RunOneAsync(nsIndex, id, scheduled, measured), CancellationToken.None);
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
            _errors.ToDictionary(kv => kv.Key, kv => kv.Value, StringComparer.Ordinal), _rec.TakeSummaries(), Settings(), EnvironmentInfo(),
            _o.MixedNamespaces
                ? _iterations.Select((it, k) => (it.Namespace, Count: new NamespaceCount(Interlocked.Read(ref _nsAttempted[k]),
                    Interlocked.Read(ref _nsCompleted[k]), Interlocked.Read(ref _nsFailed[k])))).ToDictionary(x => x.Namespace, x => x.Count, StringComparer.Ordinal)
                : null);
    }

    private async Task RunOneAsync(int nsIndex, string id, long scheduled, bool measured)
    {
        try
        {
            var lag = Stopwatch.GetElapsedTime(scheduled);
            _rec.Record("schedule_lag", lag < TimeSpan.Zero ? TimeSpan.Zero : lag, measured);
            Interlocked.Increment(ref _started);
            await _iterations[nsIndex].Iteration(id, measured);
            long now = Stopwatch.GetTimestamp();
            _rec.Record("workflow", Stopwatch.GetElapsedTime(scheduled, now), measured);
            Interlocked.Increment(ref _completed);
            Interlocked.Increment(ref _nsCompleted[nsIndex]);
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
            Interlocked.Increment(ref _nsFailed[nsIndex]);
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
        // Yalıtım ihlali (NamespaceMarker) hangi sarmalayıcıyla gelirse gelsin ayrı sayılır.
        for (var x = e; x is not null; x = x.InnerException)
        {
            if (x is Temporalio.Exceptions.ApplicationFailureException { ErrorType: NamespaceMarker.LeakErrorType })
            {
                return NamespaceMarker.LeakErrorType;
            }
        }
        // Beklenen sonuç: enjekte edilen hata bütün denemelerde sürdü (FailureInjection).
        for (var x = e; x is not null; x = x.InnerException)
        {
            if (x is Temporalio.Exceptions.ApplicationFailureException { ErrorType: FailureInjection.ErrorType })
            {
                return FailureInjection.ErrorType;
            }
        }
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
            ["RetryPercent"] = _o.RetryPercent.ToString(CultureInfo.InvariantCulture),
            ["FailPercent"] = _o.FailPercent.ToString(CultureInfo.InvariantCulture),
            ["Namespaces"] = string.Join(",", _iterations.Select(it => it.Namespace)),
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
    IReadOnlyDictionary<string, string> Environment,
    IReadOnlyDictionary<string, NamespaceCount>? Namespaces = null);

/// <summary>Karışık namespace koşusunda namespace başına başlatılan, biten ve hata veren iterasyonlar.</summary>
public sealed record NamespaceCount(long Attempted, long Completed, long Failed);
