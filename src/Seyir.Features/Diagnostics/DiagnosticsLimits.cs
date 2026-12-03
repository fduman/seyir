using System.Collections.Concurrent;
using Grpc.Core;
using Seyir.Protocol.Admin;

namespace Seyir.Features.Diagnostics;

/// <summary>
/// Teşhis RPC'lerinin (DiagnoseTaskQueue, DiagnoseWorkflow, AnalyzeCluster) yük sınırı: kimlik doğrulamasız SDK portunda sunulurlar ve
/// her biri veritabanı okuması ya da düğümler arası çağrı yapar. Aynı anda en çok <see cref="MaxConcurrent"/> teşhis çalışır;
/// fazlası beklemeden <c>ResourceExhausted</c> alır (arayüz bir sonraki yenilemede yeniden dener). Aynı sorunun cevabı
/// <see cref="ResultCache{T}"/> ile kısa süre paylaşılır: birkaç sekme ya da operatör aynı sayfayı açınca iş katlanmaz.
/// </summary>
public sealed class DiagnosticsLimits : IDisposable
{
    public const int MaxConcurrent = 8;

    /// <summary>Paylaşılan cevabın geçerlilik süresi (arayüz 4-5 sn'de bir yeniler).</summary>
    public static readonly TimeSpan SharedFor = TimeSpan.FromSeconds(2);

    /// <summary>Paylaşılan işin süre sınırı (çağıranların iptalinden bağımsız).</summary>
    public static readonly TimeSpan WorkTimeout = TimeSpan.FromSeconds(20);

    private readonly SemaphoreSlim _slots = new(MaxConcurrent);

    public ResultCache<DiagnoseTaskQueueResponse> TaskQueues { get; } = new(SharedFor);

    public ResultCache<DiagnoseWorkflowResponse> Workflows { get; } = new(SharedFor);

    public ResultCache<AnalyzeClusterResponse> Cluster { get; } = new(SharedFor);

    /// <summary>
    /// <paramref name="work"/>'ü sınır içinde ve kendi süre sınırıyla çalıştırır (paylaşılan iş tek bir çağıranın iptaline bağlı
    /// olmasın diye ayrı bir iptal belirteci alır).
    /// </summary>
    public Task<T> RunSharedAsync<T>(Func<CancellationToken, Task<T>> work) => RunAsync(async () =>
    {
        using var timeout = new CancellationTokenSource(WorkTimeout);
        return await work(timeout.Token);
    });

    public async Task<T> RunAsync<T>(Func<Task<T>> work)
    {
        ArgumentNullException.ThrowIfNull(work);
        if (!_slots.Wait(0))
        {
            throw new RpcException(new Status(StatusCode.ResourceExhausted, $"Too many concurrent diagnostics (limit {MaxConcurrent}); retry shortly."));
        }
        try
        {
            return await work();
        }
        finally
        {
            _slots.Release();
        }
    }

    public void Dispose() => _slots.Dispose();
}

/// <summary>
/// Anahtar başına kısa süreli sonuç paylaşımı: süren iş aynı anahtarla gelenlere de verilir, biten iş <c>ttl</c> boyunca yeniden
/// kullanılır; başarısız ya da iptal edilen iş paylaşılmaz (sonraki çağrı yeniden dener). Çağıranın iptali yalnızca kendi
/// beklemesini keser. Anahtar sayısı sınırlıdır: dolunca süresi geçenler atılır.
/// </summary>
public sealed class ResultCache<T>(TimeSpan ttl, TimeProvider? time = null)
{
    private const int MaxEntries = 1024;

    private readonly TimeProvider _time = time ?? TimeProvider.System;
    private readonly ConcurrentDictionary<string, (Task<T> Task, long At)> _entries = new(StringComparer.Ordinal);

    public Task<T> GetAsync(string key, Func<Task<T>> start, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(start);
        while (true)
        {
            bool found = _entries.TryGetValue(key, out var entry);
            if (found && (!entry.Task.IsCompleted || (entry.Task.IsCompletedSuccessfully && _time.GetElapsedTime(entry.At) < ttl)))
            {
                return entry.Task.WaitAsync(ct);
            }
            var job = new Task<Task<T>>(start);
            var fresh = (job.Unwrap(), _time.GetTimestamp());
            if (found ? _entries.TryUpdate(key, fresh, entry) : _entries.TryAdd(key, fresh))
            {
                job.Start(TaskScheduler.Default);
                Prune();
                return fresh.Item1.WaitAsync(ct);
            }
        }
    }

    private void Prune()
    {
        if (_entries.Count <= MaxEntries)
        {
            return;
        }
        foreach (var (key, entry) in _entries)
        {
            if (entry.Task.IsCompleted && _time.GetElapsedTime(entry.At) >= ttl)
            {
                _entries.TryRemove(new KeyValuePair<string, (Task<T>, long)>(key, entry));
            }
        }
    }
}
