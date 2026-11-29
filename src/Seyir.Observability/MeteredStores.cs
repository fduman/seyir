using System.Diagnostics;
using System.Runtime.CompilerServices;
using Seyir.Core;
using Seyir.Core.Ports;
using Seyir.Core.Queues;

namespace Seyir.Observability;

/// <summary>
/// Store'ları sarar ve her çağrıyı <c>persistence_requests</c>, <c>persistence_latency</c> ve hata metriklerine yazar
/// (Temporal: persistence metric clients). İşlem adları Temporal'ınkiler gibi CamelCase. Eşzamanlı tamamlanan çağrı
/// allocation'sız; bekleyen çağrı havuzlanmış durum makinesiyle.
/// </summary>
public static class MeteredStores
{
    /// <summary><paramref name="start"/> iç çağrıdan önce alınır: argümanlar soldan sağa değerlendirilir.</summary>
    internal static ValueTask<T> Track<T>(SeyirMetrics metrics, string service, string operation, long start, ValueTask<T> task)
    {
        if (task.IsCompletedSuccessfully)
        {
            metrics.RecordPersistence(service, operation, Elapsed(start));
            return task;
        }
        return Await(metrics, service, operation, start, task);
    }

    internal static ValueTask Track(SeyirMetrics metrics, string service, string operation, long start, ValueTask task)
    {
        if (task.IsCompletedSuccessfully)
        {
            metrics.RecordPersistence(service, operation, Elapsed(start));
            return task;
        }
        return Await(metrics, service, operation, start, task);
    }

    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private static async ValueTask<T> Await<T>(SeyirMetrics metrics, string service, string operation, long start, ValueTask<T> task)
    {
        try
        {
            var result = await task.ConfigureAwait(false);
            metrics.RecordPersistence(service, operation, Elapsed(start));
            return result;
        }
        catch (Exception ex)
        {
            metrics.RecordPersistence(service, operation, Elapsed(start), ex.GetType().Name, IsExpected(ex));
            throw;
        }
    }

    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private static async ValueTask Await(SeyirMetrics metrics, string service, string operation, long start, ValueTask task)
    {
        try
        {
            await task.ConfigureAwait(false);
            metrics.RecordPersistence(service, operation, Elapsed(start));
        }
        catch (Exception ex)
        {
            metrics.RecordPersistence(service, operation, Elapsed(start), ex.GetType().Name, IsExpected(ex));
            throw;
        }
    }

    /// <summary>İptal ve koşul çakışması store hatası sayılmaz (Temporal: ConditionFailed, ShardOwnershipLost, iptal).</summary>
    private static bool IsExpected(Exception error) => error is OperationCanceledException or JournalConflictException;

    /// <summary>Başlangıçtan bu yana geçen milisaniye (Temporal'ın OTel timer'ları gibi tam sayı).</summary>
    public static long Elapsed(long start) => (long)Stopwatch.GetElapsedTime(start).TotalMilliseconds;
}

public sealed class MeteredFlowStore(IFlowStore inner, SeyirMetrics metrics) : IFlowStore
{
    public ValueTask<CreateFlowResult> CreateAsync(CreateFlowRequest request, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, "CreateWorkflowExecution", Stopwatch.GetTimestamp(), inner.CreateAsync(request, ct));

    public ValueTask<FlowWriteOutcome> UpdateAsync(UpdateFlowRequest request, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, "UpdateWorkflowExecution", Stopwatch.GetTimestamp(), inner.UpdateAsync(request, ct));

    public ValueTask<FlowRecord?> GetAsync(CellId cell, FlowRef flow, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, "GetWorkflowExecution", Stopwatch.GetTimestamp(), inner.GetAsync(cell, flow, ct));

    public ValueTask<CurrentRun?> GetCurrentAsync(CellId cell, RealmId realm, string flowId, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, "GetCurrentExecution", Stopwatch.GetTimestamp(), inner.GetCurrentAsync(cell, realm, flowId, ct));
}

public sealed class MeteredJournalStore(IJournalStore inner, SeyirMetrics metrics) : IJournalStore
{
    public ValueTask AppendAsync(JournalAppend append, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, "AppendHistoryNodes", Stopwatch.GetTimestamp(), inner.AppendAsync(append, ct));

    public ValueTask<JournalPage> ReadAsync(JournalRead read, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, "ReadHistoryBranch", Stopwatch.GetTimestamp(), inner.ReadAsync(read, ct));
}

/// <summary>Kuyruk işlemleri Temporal'ın kategori adlarıyla: dispatch transfer, alarm timer, relay outbound.</summary>
public sealed class MeteredCellQueueStore(ICellQueueStore inner, SeyirMetrics metrics) : ICellQueueStore
{
    private static readonly string[] Get = Names("Get{0}Tasks");
    private static readonly string[] RangeComplete = Names("RangeComplete{0}Tasks");

    private static string[] Names(string format)
    {
        var names = new string[Enum.GetValues<CellQueueKind>().Max(k => (int)k) + 1];
        for (int i = 0; i < names.Length; i++)
        {
            string category = (CellQueueKind)i switch
            {
                CellQueueKind.Dispatch => "Transfer",
                CellQueueKind.Alarm => "Timer",
                CellQueueKind.Relay => "Outbound",
                CellQueueKind.Catalog => "Visibility",
                _ => "Other",
            };
            names[i] = string.Format(System.Globalization.CultureInfo.InvariantCulture, format, category);
        }
        return names;
    }

    public ValueTask<QueuePage> ReadAsync(CellId cell, CellQueueKind kind, QueueKey inclusiveMin, QueueKey exclusiveMax, int batchSize, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, Get[(int)kind], Stopwatch.GetTimestamp(), inner.ReadAsync(cell, kind, inclusiveMin, exclusiveMax, batchSize, ct));

    public ValueTask<bool> RangeCompleteAsync(CellId cell, Epoch epoch, CellQueueKind kind, QueueKey inclusiveMin, QueueKey exclusiveMax, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, RangeComplete[(int)kind], Stopwatch.GetTimestamp(), inner.RangeCompleteAsync(cell, epoch, kind, inclusiveMin, exclusiveMax, ct));

    public ValueTask<bool> ParkAsync(CellId cell, Epoch epoch, CellQueueKind kind, QueueKey key, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, "EnqueueMessageToDLQ", Stopwatch.GetTimestamp(), inner.ParkAsync(cell, epoch, kind, key, ct));
}

public sealed class MeteredLaneStore(ILaneStore inner, SeyirMetrics metrics) : ILaneStore
{
    public ValueTask<Epoch> AcquireAsync(LaneKey lane, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.Matching, "UpdateTaskQueue", Stopwatch.GetTimestamp(), inner.AcquireAsync(lane, ct));

    public ValueTask<bool> AppendAsync(LaneKey lane, Epoch epoch, IReadOnlyList<LaneTask> tasks, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.Matching, "CreateTasks", Stopwatch.GetTimestamp(), inner.AppendAsync(lane, epoch, tasks, ct));

    public ValueTask<IReadOnlyList<LaneTask>> ReadAsync(LaneKey lane, long afterTaskNo, int limit, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.Matching, "GetTasks", Stopwatch.GetTimestamp(), inner.ReadAsync(lane, afterTaskNo, limit, ct));

    public ValueTask<bool> CompleteAsync(LaneKey lane, Epoch epoch, long taskNo, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.Matching, "CompleteTasksLessThan", Stopwatch.GetTimestamp(), inner.CompleteAsync(lane, epoch, taskNo, ct));
}

public sealed class MeteredMembershipStore(IMembershipStore inner, SeyirMetrics metrics) : IMembershipStore
{
    public ValueTask<bool> HeartbeatAsync(MemberHeartbeat heartbeat, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, "UpsertClusterMembership", Stopwatch.GetTimestamp(), inner.HeartbeatAsync(heartbeat, ct));

    public ValueTask<IReadOnlyList<MemberRecord>> ListLiveAsync(CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, "GetClusterMembers", Stopwatch.GetTimestamp(), inner.ListLiveAsync(ct));

    public ValueTask LeaveAsync(string nodeId, Guid sessionId, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, "SeyirLeaveClusterMembership", Stopwatch.GetTimestamp(), inner.LeaveAsync(nodeId, sessionId, ct));

    public ValueTask<int> PruneAsync(TimeSpan expiredFor, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, "PruneClusterMembership", Stopwatch.GetTimestamp(), inner.PruneAsync(expiredFor, ct));
}

public sealed class MeteredClusterSettingsStore(IClusterSettingsStore inner, SeyirMetrics metrics) : IClusterSettingsStore
{
    public ValueTask<string> GetOrInitAsync(string name, string proposed, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, "SeyirGetOrInitClusterSetting", Stopwatch.GetTimestamp(), inner.GetOrInitAsync(name, proposed, ct));
}

public sealed class MeteredCellLeaseStore(ICellLeaseStore inner, SeyirMetrics metrics) : ICellLeaseStore
{
    public ValueTask<CellLease> GetOrCreateAsync(CellId cell, Func<Blob> initialState, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, "GetOrCreateShard", Stopwatch.GetTimestamp(), inner.GetOrCreateAsync(cell, initialState, ct));

    public ValueTask<LeaseResult> UpdateAsync(CellId cell, Epoch expected, Epoch nextEpoch, Guid owner, Blob state, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, "UpdateShard", Stopwatch.GetTimestamp(), inner.UpdateAsync(cell, expected, nextEpoch, owner, state, ct));

    public ValueTask<LeaseResult> AssertLeaseAsync(CellId cell, Epoch expected, Guid owner, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, "AssertShardOwnership", Stopwatch.GetTimestamp(), inner.AssertLeaseAsync(cell, expected, owner, ct));
}
