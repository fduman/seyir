using Temporalio.Api.Enums.V1;
using Temporalio.Api.Query.V1;

namespace Seyir.Core.Flows;

/// <summary>Query'nin flow'un sahibindeki karar sonucu (Temporal: history QueryWorkflow).</summary>
public enum QueryPlanKind : byte
{
    /// <summary>Run yok.</summary>
    NotFound,

    /// <summary>Run kapanmış ve <see cref="QueryRejectCondition"/> query'yi reddediyor; yanıt QueryRejected'dır.</summary>
    Rejected,

    /// <summary>Query şu an cevaplanamaz (Temporal: WorkflowNotReady); mesaj <see cref="QueryPlan.Message"/>.</summary>
    NotReady,

    /// <summary>Bekletilmiş query sınırı dolu (Temporal: ErrConsistentQueryBufferExceeded, BusyWorkflow).</summary>
    BufferFull,

    /// <summary>Bekleyen ya da çalışan turn yok: query doğrudan bir runner'a gider (<see cref="QueryPlan.Target"/>).</summary>
    Direct,

    /// <summary>Turn bekliyor ya da çalışıyor: query o turn'le (ya da sonrakiyle) cevaplanır (<see cref="QueryPlan.Buffered"/>).</summary>
    Buffered,
}

/// <summary>Doğrudan query'nin hedefi: run ve task queue'su.</summary>
public sealed record QueryTarget(FlowRef Flow, string TaskQueue)
{
    /// <summary>Run sticky ise worker'ın sticky kuyruğu (query önce oraya, history'siz); değilse null.</summary>
    public string? StickyQueue { get; init; }

    /// <summary>Sticky query'nin cevap için en çok bekleyeceği süre (Temporal: sticky schedule-to-start).</summary>
    public TimeSpan StickyTimeout { get; init; }

    /// <summary>Sticky query görevinin alanları (history taşınmadığı için plan anında alınır).</summary>
    public string WorkflowType { get; init; } = "";

    public long PreviousStartedEventId { get; init; }
}

/// <summary>Query görevi için run'ın history'si ve poll yanıtının alanları.</summary>
public sealed record QueryHistory(string WorkflowType, long PreviousStartedEventId, IReadOnlyList<Temporalio.Api.History.V1.HistoryEvent> History);

public readonly record struct QueryPlan(QueryPlanKind Kind, QueryTarget? Target = null, WorkflowExecutionStatus Status = default,
    string? Message = null, BufferedQuery? Buffered = null);

/// <summary>Bekletilmiş query'nin sonu.</summary>
public enum BufferedQueryState : byte
{
    /// <summary>Turn query'yi cevapladı (<see cref="BufferedQueryOutcome.Result"/> başarılı ya da başarısız).</summary>
    Answered,

    /// <summary>Cevap geçersiz (ör. boyut sınırı); hata <see cref="BufferedQueryOutcome.Message"/>.</summary>
    Failed,

    /// <summary>Turn query'yi cevaplamadan bitti ve yeni turn yok: query doğrudan gönderilmeli (Temporal: Unblocked).</summary>
    Unblocked,

    /// <summary>Cell bu düğümden gitti: istemci yeniden denemeli (Temporal: ErrBufferedQueryCleared).</summary>
    Cleared,
}

public readonly record struct BufferedQueryOutcome(BufferedQueryState State, WorkflowQueryResult? Result = null, string? Message = null);

/// <summary>Turn'ü bekleyen query. Kalıcı değildir; motor ve cell bu düğümdeyken yaşar.</summary>
public sealed class BufferedQuery
{
    private readonly TaskCompletionSource<BufferedQueryOutcome> _done = new(TaskCreationOptions.RunContinuationsAsynchronously);

    internal BufferedQuery(FlowRef flow, WorkflowQuery query)
    {
        Flow = flow;
        Query = query;
    }

    public string Id { get; } = Guid.CreateVersion7().ToString();
    public FlowRef Flow { get; }
    public WorkflowQuery Query { get; }
    public Task<BufferedQueryOutcome> Outcome => _done.Task;

    internal bool Finish(BufferedQueryOutcome outcome) => _done.TrySetResult(outcome);
}

/// <summary>
/// Motorun bekletilmiş query'leri (Temporal: mutable state'in query registry'si). Bir query, flow'un turn'ü beklerken
/// ya da çalışırken gelirse burada bekler: sonraki başlatılan turn'e eklenir (her denemede yeniden), turn'ün
/// tamamlanmasıyla cevaplanır. Turn cevaplamadan biter ve yeni turn kalmazsa query serbest bırakılır, çağıran onu
/// doğrudan gönderir. Kayıtlar flow'un kilidi altında değişir (turn başlatma ve tamamlama ile aynı sıra).
/// </summary>
internal sealed class FlowQueryBuffer
{
    private readonly Lock _lock = new();
    private readonly Dictionary<FlowRef, List<BufferedQuery>> _byFlow = [];
    private bool _cleared;

    public bool Has(FlowRef flow)
    {
        lock (_lock)
        {
            return _byFlow.ContainsKey(flow);
        }
    }

    /// <summary>Sınır doluysa null; motor bırakıldıysa sonucu <see cref="BufferedQueryState.Cleared"/> olan kayıt.</summary>
    public BufferedQuery? TryAdd(FlowRef flow, WorkflowQuery query, int max)
    {
        var buffered = new BufferedQuery(flow, query);
        lock (_lock)
        {
            if (_cleared)
            {
                buffered.Finish(new BufferedQueryOutcome(BufferedQueryState.Cleared));
                return buffered;
            }
            _byFlow.TryGetValue(flow, out var list);
            if ((list?.Count ?? 0) >= max)
            {
                return null;
            }
            if (list is null)
            {
                list = [];
                _byFlow[flow] = list;
            }
            list.Add(buffered);
        }
        return buffered;
    }

    /// <summary>Başlatılan turn'e eklenecek query'ler (boşsa null).</summary>
    public Dictionary<string, WorkflowQuery>? Pending(FlowRef flow)
    {
        lock (_lock)
        {
            return _byFlow.TryGetValue(flow, out var list) ? list.ToDictionary(q => q.Id, q => q.Query) : null;
        }
    }

    /// <summary>Turn'ün cevapları. Bilinmeyen kimlikler (süresi dolmuş ya da başka run'ın) yok sayılır.</summary>
    public void Answer(FlowRef flow, IReadOnlyDictionary<string, WorkflowQueryResult> results, int maxBytes)
    {
        if (results.Count == 0)
        {
            return;
        }
        List<(BufferedQuery Query, WorkflowQueryResult Result)> answered = [];
        lock (_lock)
        {
            if (!_byFlow.TryGetValue(flow, out var list))
            {
                return;
            }
            for (int i = list.Count - 1; i >= 0; i--)
            {
                if (results.TryGetValue(list[i].Id, out var result))
                {
                    answered.Add((list[i], result));
                    list.RemoveAt(i);
                }
            }
            if (list.Count == 0)
            {
                _byFlow.Remove(flow);
            }
        }
        foreach (var (query, result) in answered)
        {
            query.Finish(result.Answer is { } answer && answer.CalculateSize() > maxBytes
                ? new BufferedQueryOutcome(BufferedQueryState.Failed, Message: "Query result size exceeds the limit.")
                : new BufferedQueryOutcome(BufferedQueryState.Answered, result));
        }
    }

    /// <summary>Flow'un bütün query'lerini serbest bırakır (bekleyen turn kalmadı).</summary>
    public void Unblock(FlowRef flow) => Finish(flow, BufferedQueryState.Unblocked);

    /// <summary>Flow'un durumu belirsiz (yazının sonucu bilinmiyor): query'leri yeniden denensin.</summary>
    public void Clear(FlowRef flow) => Finish(flow, BufferedQueryState.Cleared);

    public void Remove(BufferedQuery query)
    {
        lock (_lock)
        {
            if (_byFlow.TryGetValue(query.Flow, out var list) && list.Remove(query) && list.Count == 0)
            {
                _byFlow.Remove(query.Flow);
            }
        }
    }

    /// <summary>Motor bırakıldı (cell başka düğüme geçti): bekleyenler yeniden denesin, yenileri kabul edilmez.</summary>
    public void Clear()
    {
        List<BufferedQuery> all;
        lock (_lock)
        {
            _cleared = true;
            all = [.. _byFlow.Values.SelectMany(l => l)];
            _byFlow.Clear();
        }
        foreach (var q in all)
        {
            q.Finish(new BufferedQueryOutcome(BufferedQueryState.Cleared));
        }
    }

    private void Finish(FlowRef flow, BufferedQueryState state)
    {
        List<BufferedQuery>? list;
        lock (_lock)
        {
            _byFlow.Remove(flow, out list);
        }
        foreach (var q in list ?? [])
        {
            q.Finish(new BufferedQueryOutcome(state));
        }
    }
}
