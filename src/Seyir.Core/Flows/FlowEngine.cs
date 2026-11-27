using Seyir.Core.Cells;
using Seyir.Core.Ports;
using Seyir.Protocol.Persistence;
using Temporalio.Api.History.V1;

namespace Seyir.Core.Flows;

public sealed record FlowEngineOptions
{
    /// <summary>Bellekte tutulan en fazla flow (LRU değil, boşta olanlar atılır).</summary>
    public int MaxCachedFlows { get; init; } = 10_000;

    /// <summary>Tek bir journal düğümünün (bir yazının olayları) en büyük boyutu.</summary>
    public int MaxEventBatchBytes { get; init; } = 2 * 1024 * 1024;

    /// <summary>Gelen kutusunda (turn çalışırken biriken olaylar) en fazla kayıt.</summary>
    public int MaxInboxEvents { get; init; } = 1_000;

    public int MaxPendingSteps { get; init; } = 2_000;

    public int MaxPendingAlarms { get; init; } = 2_000;

    /// <summary>Koşul hatasında (önbellek bayat) yeniden yükleyip deneme sayısı.</summary>
    public int MaxConditionRetries { get; init; } = 3;

    public TimeProvider Time { get; init; } = TimeProvider.System;
}

public enum FlowCallStatus : byte
{
    Ok = 1,

    /// <summary>İstek güncel durumla uyuşmuyor (eski bir turn, bitmiş bir step); hiçbir şey yazılmadı.</summary>
    Stale = 2,

    /// <summary>Flow çalıştırması kapanmış.</summary>
    Closed = 3,

    /// <summary>İstek geçersiz.</summary>
    Invalid = 4,

    NotFound = 5,

    /// <summary>Aynı flow ID'si ile çalışan bir çalıştırma var (farklı istek ID'si).</summary>
    AlreadyRunning = 6,

    /// <summary>Boyut ya da sayı sınırı aşıldı; değişiklikler atıldı (kural 6: sınırsız büyüme yok).</summary>
    LimitExceeded = 7,

    /// <summary>Bu düğüm artık cell'in sahibi değil; istek sahibine yönlendirilmeli.</summary>
    CellLost = 8,

    /// <summary>Tekrarlanan koşul hataları; çağıran yeniden denemeli.</summary>
    Conflict = 9,

    /// <summary>Turn'ün komutları reddedildi; başarısızlık yazıldı (bkz. <see cref="FlowMachine.LastRejection"/>).</summary>
    Rejected = 10,
}

/// <summary><see cref="RunId"/>: başlatmada yeni ya da (tekrar eden istekte) mevcut çalıştırma.</summary>
public readonly record struct FlowCallResult(FlowCallStatus Status, Guid RunId = default)
{
    public bool IsOk => Status == FlowCallStatus.Ok;
}

/// <summary>
/// Bir cell'in flow yazma yolu (Temporal: history engine + workflow cache). Her flow için tek yazar: istekler
/// flow başına bir kilitle sıralanır, durum bellekte tutulur. Her işlem:
/// 1. durum makinesinde uygulanır (saf, I/O yok),
/// 2. yeni olaylar journal'a yazılır (kural 4: önce journal; flow yazısı başarısız olursa düğüm sahipsiz kalır ve okumada elenir),
/// 3. flow durumu + parçalar + gelen kutusu + kuyruk task'ları tek transaction'da, cell epoch'u koşuluyla yazılır.
/// Herhangi bir hata ya da belirsiz sonuçta bellekteki durum atılır ve bir sonraki istekte kayıttan yüklenir.
/// </summary>
public sealed class FlowEngine
{
    private readonly CellContext _cell;
    private readonly IFlowStore _flows;
    private readonly IJournalStore _journal;
    private readonly FlowEngineOptions _options;
    private readonly Dictionary<FlowRef, Entry> _entries = [];
    private readonly Lock _entriesLock = new();

    public FlowEngine(CellContext cell, IFlowStore flows, IJournalStore journal, FlowEngineOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(cell);
        ArgumentNullException.ThrowIfNull(flows);
        ArgumentNullException.ThrowIfNull(journal);
        _cell = cell;
        _flows = flows;
        _journal = journal;
        _options = options ?? new FlowEngineOptions();
    }

    /// <summary>Bir yazı commit edildikten sonra çağrılır (kuyruk işleyicilerini uyandırmak için). Hızlı ve atmayan olmalı.</summary>
    public Action? AfterCommit { get; set; }

    public int CachedFlows
    {
        get
        {
            lock (_entriesLock)
            {
                return _entries.Count;
            }
        }
    }

    // ------------------------------------------------------------------ başlatma

    /// <summary>
    /// Yeni bir çalıştırma başlatır. Aynı istek ID'siyle tekrar gelirse mevcut çalıştırmayı döner (idempotent).
    /// Faz 1 ID yeniden kullanım politikası: kapanmış bir çalıştırmanın ID'si yeniden kullanılabilir; çalışan varsa reddedilir.
    /// </summary>
    public async ValueTask<FlowCallResult> StartAsync(FlowStartRequest request, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(request);
        var mode = FlowCreateMode.BrandNew;
        Guid? previous = null;

        for (int attempt = 0; attempt <= _options.MaxConditionRetries; attempt++)
        {
            var now = _options.Time.GetUtcNow();
            var machine = FlowMachine.Start(request, Guid.NewGuid(), Guid.NewGuid(), now);
            var changes = machine.TakeChanges();
            if (CheckLimits(machine) is { } limit)
            {
                return limit;
            }

            var ticket = await _cell.BeginWriteAsync(FlowCodec.IdsNeeded(changes.Tasks), FlowCodec.EarliestAlarm(changes.Tasks), ct);
            if (ticket is not { } t)
            {
                return new FlowCallResult(FlowCallStatus.CellLost);
            }

            CreateFlowResult created;
            bool outcomeKnown = true;
            try
            {
                if (!await TryAppendJournalAsync(machine, changes.Events, t, ct))
                {
                    return new FlowCallResult(FlowCallStatus.LimitExceeded);
                }
                var snapshot = FlowCodec.ToSnapshot(machine, FlowCodec.AssignKeys(changes.Tasks, t));
                try
                {
                    created = await _flows.CreateAsync(new CreateFlowRequest(_cell.Cell, t.Epoch, mode, snapshot, previous), ct);
                }
                catch (CommitOutcomeUnknownException)
                {
                    outcomeKnown = false;
                    throw;
                }
            }
            finally
            {
                await _cell.CompleteWriteAsync(t, outcomeKnown);
            }

            switch (created.Outcome)
            {
                case FlowWriteOutcome.Committed:
                    var flow = FlowCodec.RefOf(machine.Info);
                    await RememberAsync(flow, machine, stateVersion: 1, ct);
                    AfterCommit?.Invoke();
                    return new FlowCallResult(FlowCallStatus.Ok, flow.RunId);

                case FlowWriteOutcome.LeaseLost when _cell.IsFencedByOwnRenewal(t):
                    continue; // kendi yenilememiz fence'ledi: yeni epoch'la tekrar

                case FlowWriteOutcome.LeaseLost:
                    return new FlowCallResult(FlowCallStatus.CellLost);
            }

            // Koşul hatası: bu flow ID'sinin bir current'ı var.
            var existing = created.Existing!;
            if (existing.CreateRequestId == request.RequestId)
            {
                return new FlowCallResult(FlowCallStatus.Ok, existing.RunId); // aynı isteğin tekrarı
            }
            if (existing.Status == FlowRunStatus.Running)
            {
                return new FlowCallResult(FlowCallStatus.AlreadyRunning, existing.RunId);
            }
            mode = FlowCreateMode.ReplaceClosed;
            previous = existing.RunId;
        }
        return new FlowCallResult(FlowCallStatus.Conflict);
    }

    // ------------------------------------------------------------------ güncelleme

    /// <summary>
    /// Bir çalıştırmaya işlem uygular. <paramref name="operation"/> saf olmalı: koşul hatasında durum yeniden
    /// yüklenip tekrar çağrılabilir.
    /// </summary>
    public async ValueTask<FlowCallResult> UpdateAsync(FlowRef flow, Func<FlowMachine, DateTimeOffset, FlowOpResult> operation, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(operation);
        var entry = Acquire(flow);
        try
        {
            await entry.Lock.WaitAsync(ct);
            try
            {
                for (int attempt = 0; attempt <= _options.MaxConditionRetries; attempt++)
                {
                    if (entry.Machine is null && !await LoadAsync(entry, flow, ct))
                    {
                        return new FlowCallResult(FlowCallStatus.NotFound);
                    }
                    var machine = entry.Machine!;
                    var result = operation(machine, _options.Time.GetUtcNow());
                    var changes = machine.TakeChanges();
                    bool writes = result is FlowOpResult.Ok or FlowOpResult.Rejected; // reddedilen turn de yazılır
                    if (!writes || changes.IsEmpty)
                    {
                        if (!changes.IsEmpty)
                        {
                            entry.Forget(); // reddedilen işlem durumu değiştirmemeli; değiştirdiyse güvenme
                        }
                        return new FlowCallResult(Map(result), flow.RunId);
                    }
                    if (CheckLimits(machine) is { } limit)
                    {
                        entry.Forget();
                        return limit;
                    }

                    var outcome = await WriteAsync(entry, machine, changes, ct);
                    switch (outcome)
                    {
                        case WriteResult.Committed:
                            AfterCommit?.Invoke();
                            return new FlowCallResult(Map(result), flow.RunId);
                        case WriteResult.CellLost:
                            return new FlowCallResult(FlowCallStatus.CellLost);
                        case WriteResult.LimitExceeded:
                            return new FlowCallResult(FlowCallStatus.LimitExceeded);
                        default:
                            entry.Forget(); // bayat önbellek ya da kendi kira yenilememiz: yeniden yükle, tekrar dene
                            continue;
                    }
                }
                return new FlowCallResult(FlowCallStatus.Conflict);
            }
            finally
            {
                entry.Lock.Release();
            }
        }
        finally
        {
            Release(flow, entry);
        }
    }

    /// <summary>Flow ID'sinin güncel çalıştırmasına işlem uygular (signal gibi run ID'siz istekler).</summary>
    public async ValueTask<FlowCallResult> UpdateCurrentAsync(RealmId realm, string flowId, Func<FlowMachine, DateTimeOffset, FlowOpResult> operation, CancellationToken ct)
    {
        var current = await _flows.GetCurrentAsync(_cell.Cell, realm, flowId, ct);
        if (current is null)
        {
            return new FlowCallResult(FlowCallStatus.NotFound);
        }
        return await UpdateAsync(new FlowRef(realm, flowId, current.RunId), operation, ct);
    }

    /// <summary>Okuma: işlem bellekteki durumu değiştirmemeli (ör. turn için yanıt hazırlama).</summary>
    public async ValueTask<T?> ReadAsync<T>(FlowRef flow, Func<FlowMachine, T> read, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(read);
        var entry = Acquire(flow);
        try
        {
            await entry.Lock.WaitAsync(ct);
            try
            {
                if (entry.Machine is null && !await LoadAsync(entry, flow, ct))
                {
                    return default;
                }
                return read(entry.Machine!);
            }
            finally
            {
                entry.Lock.Release();
            }
        }
        finally
        {
            Release(flow, entry);
        }
    }

    // ------------------------------------------------------------------ yazma

    private enum WriteResult : byte
    {
        Committed,
        Retry,
        CellLost,
        LimitExceeded,
    }

    private async ValueTask<WriteResult> WriteAsync(Entry entry, FlowMachine machine, FlowChanges changes, CancellationToken ct)
    {
        var ticket = await _cell.BeginWriteAsync(FlowCodec.IdsNeeded(changes.Tasks), FlowCodec.EarliestAlarm(changes.Tasks), ct);
        if (ticket is not { } t)
        {
            entry.Forget();
            return WriteResult.CellLost;
        }

        FlowWriteOutcome outcome;
        bool outcomeKnown = true;
        try
        {
            if (!await TryAppendJournalAsync(machine, changes.Events, t, ct))
            {
                entry.Forget();
                return WriteResult.LimitExceeded;
            }
            var mutation = FlowCodec.ToMutation(machine, changes, entry.StateVersion, FlowCodec.AssignKeys(changes.Tasks, t));
            try
            {
                outcome = await _flows.UpdateAsync(new UpdateFlowRequest(_cell.Cell, t.Epoch, FlowUpdateMode.UpdateCurrent, mutation), ct);
            }
            catch (CommitOutcomeUnknownException)
            {
                outcomeKnown = false;
                throw;
            }
        }
        catch (StateTooLargeException)
        {
            entry.Forget();
            return WriteResult.LimitExceeded;
        }
        catch
        {
            entry.Forget(); // bellekteki durum kayıttan ayrışmış olabilir
            throw;
        }
        finally
        {
            await _cell.CompleteWriteAsync(t, outcomeKnown);
        }

        switch (outcome)
        {
            case FlowWriteOutcome.Committed:
                entry.StateVersion++;
                return WriteResult.Committed;
            case FlowWriteOutcome.LeaseLost when !_cell.IsFencedByOwnRenewal(t):
                entry.Forget();
                return WriteResult.CellLost;
            default:
                return WriteResult.Retry;
        }
    }

    /// <summary>
    /// Olayları tek bir journal düğümü olarak yazar ve flow bilgisindeki zincir ucunu ilerletir.
    /// Olaylar sınırı aşıyorsa hiçbir şey yazmaz ve false döner.
    /// </summary>
    private async ValueTask<bool> TryAppendJournalAsync(FlowMachine machine, IReadOnlyList<HistoryEvent> events, WriteTicket ticket, CancellationToken ct)
    {
        if (events.Count == 0)
        {
            return true;
        }
        var info = machine.Info;
        var blob = FlowCodec.EncodeEvents(events);
        if (blob.Data.Length > _options.MaxEventBatchBytes)
        {
            return false;
        }
        long txn = FlowCodec.TxnIdOf(ticket);
        long node = events[0].EventId;
        var tree = new Guid(info.JournalTreeId.Span);
        var branch = new Guid(info.JournalBranchId.Span);
        await _journal.AppendAsync(new JournalAppend(_cell.Cell, tree, branch, node, txn, info.LastJournalTxnId, info.LastWriteVersion, blob), ct);
        info.LastJournalNodeId = node;
        info.LastJournalTxnId = txn;
        return true;
    }

    private FlowCallResult? CheckLimits(FlowMachine machine)
    {
        bool exceeded = machine.Steps.Count > _options.MaxPendingSteps
            || machine.Alarms.Count > _options.MaxPendingAlarms
            || machine.Inbox.Count > _options.MaxInboxEvents; // TakeChanges eklenenleri zaten kalıcı gelen kutusuna taşıdı
        return exceeded ? new FlowCallResult(FlowCallStatus.LimitExceeded) : null;
    }

    private static FlowCallStatus Map(FlowOpResult result) => result switch
    {
        FlowOpResult.Ok => FlowCallStatus.Ok,
        FlowOpResult.Stale => FlowCallStatus.Stale,
        FlowOpResult.Closed => FlowCallStatus.Closed,
        FlowOpResult.Rejected => FlowCallStatus.Rejected,
        _ => FlowCallStatus.Invalid,
    };

    // ------------------------------------------------------------------ önbellek

    private async ValueTask<bool> LoadAsync(Entry entry, FlowRef flow, CancellationToken ct)
    {
        var record = await _flows.GetAsync(_cell.Cell, flow, ct);
        if (record is null)
        {
            return false;
        }
        entry.Machine = FlowCodec.Load(record);
        entry.StateVersion = record.Snapshot.StateVersion;
        return true;
    }

    private async ValueTask RememberAsync(FlowRef flow, FlowMachine machine, long stateVersion, CancellationToken ct)
    {
        var entry = Acquire(flow);
        try
        {
            await entry.Lock.WaitAsync(ct);
            try
            {
                if (entry.Machine is null)
                {
                    entry.Machine = machine;
                    entry.StateVersion = stateVersion;
                }
            }
            finally
            {
                entry.Lock.Release();
            }
        }
        finally
        {
            Release(flow, entry);
        }
    }

    private Entry Acquire(FlowRef flow)
    {
        lock (_entriesLock)
        {
            if (!_entries.TryGetValue(flow, out var entry))
            {
                entry = new Entry();
                _entries[flow] = entry;
            }
            entry.Users++;
            return entry;
        }
    }

    private void Release(FlowRef flow, Entry entry)
    {
        lock (_entriesLock)
        {
            entry.Users--;
            if (entry.Users == 0 && entry.Machine is null)
            {
                _entries.Remove(flow); // boş kayıt tutma
                entry.Dispose();
            }
            if (_entries.Count > _options.MaxCachedFlows)
            {
                EvictIdleLocked();
            }
        }
    }

    /// <summary>Kullanılmayan kayıtların bir kısmını atar (en fazla sınırın onda biri kadar yer açar).</summary>
    private void EvictIdleLocked()
    {
        int target = _options.MaxCachedFlows - Math.Max(1, _options.MaxCachedFlows / 10);
        List<FlowRef>? idle = null;
        foreach (var (key, value) in _entries)
        {
            if (_entries.Count - (idle?.Count ?? 0) <= target)
            {
                break;
            }
            if (value.Users == 0)
            {
                (idle ??= []).Add(key);
            }
        }
        if (idle is not null)
        {
            foreach (var key in idle)
            {
                if (_entries.Remove(key, out var removed))
                {
                    removed.Dispose();
                }
            }
        }
    }

    /// <summary>Kullanıcısı (<see cref="Users"/>) kalmayınca sözlükten çıkarılır ve atılır; bekleyen yoktur.</summary>
    private sealed class Entry : IDisposable
    {
        public SemaphoreSlim Lock { get; } = new(1, 1);
        public FlowMachine? Machine { get; set; }
        public long StateVersion { get; set; }

        /// <summary>Yalnızca o kayıtla <see cref="Users"/> kilidi altında değişir.</summary>
        public int Users { get; set; }

        public void Forget()
        {
            Machine = null;
            StateVersion = 0;
        }

        public void Dispose() => Lock.Dispose();
    }
}
