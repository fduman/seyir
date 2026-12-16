using System.Diagnostics;
using System.Runtime.CompilerServices;
using Seyir.Core;
using Seyir.Core.Ports;
using Seyir.Core.Queues;

namespace Seyir.Observability;

/// <summary>
/// Store'ları sarar ve her çağrıyı <c>persistence_requests</c>, <c>persistence_latency</c> ve hata metriklerine yazar, span açar
/// (Temporal: persistence metric clients). İşlem adları Temporal'ınkiler gibi CamelCase. Eşzamanlı tamamlanan çağrı
/// allocation'sız; bekleyen çağrı havuzlanmış durum makinesiyle.
/// </summary>
public static class MeteredStores
{
    internal static ValueTask<T> Track<T>(SeyirMetrics metrics, string service, StoreCall call, ValueTask<T> task)
    {
        if (task.IsCompletedSuccessfully)
        {
            call.Succeeded(metrics, service);
            return task;
        }
        return Await(metrics, service, call, task);
    }

    internal static ValueTask Track(SeyirMetrics metrics, string service, StoreCall call, ValueTask task)
    {
        if (task.IsCompletedSuccessfully)
        {
            call.Succeeded(metrics, service);
            return task;
        }
        return Await(metrics, service, call, task);
    }

    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private static async ValueTask<T> Await<T>(SeyirMetrics metrics, string service, StoreCall call, ValueTask<T> task)
    {
        try
        {
            var result = await task.ConfigureAwait(false);
            call.Succeeded(metrics, service);
            return result;
        }
        catch (Exception ex)
        {
            call.Failed(metrics, service, ex);
            throw;
        }
    }

    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder))]
    private static async ValueTask Await(SeyirMetrics metrics, string service, StoreCall call, ValueTask task)
    {
        try
        {
            await task.ConfigureAwait(false);
            call.Succeeded(metrics, service);
        }
        catch (Exception ex)
        {
            call.Failed(metrics, service, ex);
            throw;
        }
    }

    /// <summary>İptal ve koşul çakışması store hatası sayılmaz (Temporal: ConditionFailed, ShardOwnershipLost, iptal).</summary>
    internal static bool IsExpected(Exception error) => error is OperationCanceledException or JournalConflictException;

    /// <summary>Başlangıçtan bu yana geçen milisaniye (Temporal'ın OTel timer'ları gibi tam sayı).</summary>
    public static long Elapsed(long start) => (long)Stopwatch.GetElapsedTime(start).TotalMilliseconds;
}

/// <summary>
/// Bir store işlemi: metrik adı (Temporal'ın persistence işlem adı) ve span adı
/// (Temporal: <c>persistence.&lt;Store&gt;/&lt;Method&gt;</c>, öznitelikleri persistence.store ve persistence.method).
/// Store adları Temporal'daki karşılıkları: flow, journal ve kuyruk ExecutionStore; lane TaskStore; cell kirası
/// ShardStore; üyelik ve küme ayarları ClusterMetadataStore.
/// </summary>
public sealed class StoreOp(string store, string operation, bool visibility = false)
{
    /// <summary>Görünürlük deposu işlemi (<c>visibility_persistence_*</c> metrikleri).</summary>
    public bool Visibility { get; } = visibility;

    public string Store { get; } = store;

    public string Operation { get; } = operation;

    public string SpanName { get; } = $"persistence.{store}/{operation}";

    /// <summary>
    /// İç çağrıdan önce çağrılır (argümanlar soldan sağa değerlendirilir). Span yaprak: Current olmaz, iç çağrı
    /// senkron istisna fırlatsa bile çağıranın trace bağlamı bozulmaz. Ebeveyni yoksa (heartbeat, kira yenileme, liste
    /// tazeleme gibi arka plan döngüleri) span açılmaz: boşta duran düğüm her biri için tek span'lık trace göndermesin.
    /// </summary>
    internal StoreCall Begin()
    {
        var span = Activity.Current is null ? null : SeyirTracing.StartLeaf(SpanName, ActivityKind.Internal);
        if (span is not null)
        {
            span.SetTag("persistence.store", Store);
            span.SetTag("persistence.method", Operation);
        }
        return new StoreCall(this, Stopwatch.GetTimestamp(), span);
    }
}

internal readonly record struct StoreCall(StoreOp Op, long Start, Activity? Span)
{
    public void Succeeded(SeyirMetrics metrics, string service)
    {
        metrics.RecordPersistence(service, Op.Operation, MeteredStores.Elapsed(Start), visibility: Op.Visibility);
        Span?.Stop();
    }

    public void Failed(SeyirMetrics metrics, string service, Exception error)
    {
        bool expected = MeteredStores.IsExpected(error);
        metrics.RecordPersistence(service, Op.Operation, MeteredStores.Elapsed(Start), error.GetType().Name, expected, Op.Visibility);
        SeyirTracing.Fail(Span, error, expected);
        Span?.Stop();
    }
}

public sealed class MeteredFlowStore(IFlowStore inner, SeyirMetrics metrics) : IFlowStore
{
    private static readonly StoreOp CreateWorkflowExecution = new("ExecutionStore", "CreateWorkflowExecution");
    private static readonly StoreOp UpdateWorkflowExecution = new("ExecutionStore", "UpdateWorkflowExecution");
    private static readonly StoreOp GetWorkflowExecution = new("ExecutionStore", "GetWorkflowExecution");
    private static readonly StoreOp GetCurrentExecution = new("ExecutionStore", "GetCurrentExecution");
    private static readonly StoreOp FindStoredExecutions = new("ExecutionStore", "SeyirFindStoredExecutions");
    private static readonly StoreOp ListConcreteExecutions = new("ExecutionStore", "ListConcreteExecutions");
    private static readonly StoreOp DeleteWorkflowExecution = new("ExecutionStore", "DeleteWorkflowExecution");
    private static readonly StoreOp DeleteRealmExecutions = new("ExecutionStore", "SeyirDeleteRealmExecutions");
    private static readonly StoreOp DeleteHistoryBranch = new("ExecutionStore", "DeleteHistoryBranch");
    private static readonly StoreOp GetAllHistoryTreeBranches = new("ExecutionStore", "GetAllHistoryTreeBranches");
    private static readonly StoreOp EnqueueTasks = new("ExecutionStore", "SeyirEnqueueTasks");

    public ValueTask<CreateFlowResult> CreateAsync(CreateFlowRequest request, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, CreateWorkflowExecution.Begin(), inner.CreateAsync(request, ct));

    public ValueTask<FlowWriteOutcome> UpdateAsync(UpdateFlowRequest request, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, UpdateWorkflowExecution.Begin(), inner.UpdateAsync(request, ct));

    public ValueTask<FlowRecord?> GetAsync(CellId cell, FlowRef flow, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, GetWorkflowExecution.Begin(), inner.GetAsync(cell, flow, ct));

    public ValueTask<IReadOnlyList<FlowRef>> FindStoredAsync(CellId cell, IReadOnlyCollection<FlowRef> flows, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, FindStoredExecutions.Begin(), inner.FindStoredAsync(cell, flows, ct));

    public ValueTask<CurrentRun?> GetCurrentAsync(CellId cell, RealmId realm, string flowId, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, GetCurrentExecution.Begin(), inner.GetCurrentAsync(cell, realm, flowId, ct));

    public ValueTask<IReadOnlyList<FlowRunSummary>> ListRunsAsync(CellId cell, FlowRef? after, int limit, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, ListConcreteExecutions.Begin(), inner.ListRunsAsync(cell, after, limit, ct));

    public ValueTask<(FlowWriteOutcome Outcome, int Deleted)> DeleteRealmRunsAsync(DeleteRealmRunsRequest request, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, DeleteRealmExecutions.Begin(), inner.DeleteRealmRunsAsync(request, ct));

    public ValueTask<FlowWriteOutcome> DeleteRunAsync(DeleteRunRequest request, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, DeleteWorkflowExecution.Begin(), inner.DeleteRunAsync(request, ct));

    public ValueTask<int> DeleteJournalTreeAsync(CellId cell, Guid tree, int limit, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, DeleteHistoryBranch.Begin(), inner.DeleteJournalTreeAsync(cell, tree, limit, ct));

    public ValueTask<FlowWriteOutcome> EnqueueAsync(CellId cell, Epoch epoch, IReadOnlyList<QueuedTask> tasks, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, EnqueueTasks.Begin(), inner.EnqueueAsync(cell, epoch, tasks, ct));

    public ValueTask<JournalTreeScan> ScanOrphanJournalTreesAsync(CellId cell, Guid? after, long writtenBeforeTxn, int limit, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, GetAllHistoryTreeBranches.Begin(), inner.ScanOrphanJournalTreesAsync(cell, after, writtenBeforeTxn, limit, ct));
}

public sealed class MeteredJournalStore(IJournalStore inner, SeyirMetrics metrics) : IJournalStore
{
    private static readonly StoreOp AppendHistoryNodes = new("ExecutionStore", "AppendHistoryNodes");
    private static readonly StoreOp ReadHistoryBranch = new("ExecutionStore", "ReadHistoryBranch");

    public ValueTask AppendAsync(JournalAppend append, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, AppendHistoryNodes.Begin(), inner.AppendAsync(append, ct));

    public ValueTask<JournalPage> ReadAsync(JournalRead read, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, ReadHistoryBranch.Begin(), inner.ReadAsync(read, ct));
}

/// <summary>Kuyruk işlemleri Temporal'ın kategori adlarıyla: dispatch transfer, alarm timer, relay outbound.</summary>
public sealed class MeteredCellQueueStore(ICellQueueStore inner, SeyirMetrics metrics) : ICellQueueStore
{
    private static readonly StoreOp EnqueueMessageToDLQ = new("Queue", "EnqueueMessageToDLQ");
    private static readonly StoreOp[] Get = Names("Get{0}Tasks");
    private static readonly StoreOp[] RangeComplete = Names("RangeComplete{0}Tasks");

    private static StoreOp[] Names(string format)
    {
        var names = new StoreOp[Enum.GetValues<CellQueueKind>().Max(k => (int)k) + 1];
        for (int i = 0; i < names.Length; i++)
        {
            string category = (CellQueueKind)i switch
            {
                CellQueueKind.Dispatch => "Transfer",
                CellQueueKind.Alarm => "Timer",
                CellQueueKind.Relay => "Outbound",
                CellQueueKind.Catalog => "Visibility",
                CellQueueKind.Outbound => "Nexus",
                _ => "Other",
            };
            names[i] = new StoreOp("ExecutionStore", string.Format(System.Globalization.CultureInfo.InvariantCulture, format, category));
        }
        return names;
    }

    public ValueTask<QueuePage> ReadAsync(CellId cell, CellQueueKind kind, QueueKey inclusiveMin, QueueKey exclusiveMax, int batchSize, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, Get[(int)kind].Begin(), inner.ReadAsync(cell, kind, inclusiveMin, exclusiveMax, batchSize, ct));

    public ValueTask<bool> RangeCompleteAsync(CellId cell, Epoch epoch, CellQueueKind kind, QueueKey inclusiveMin, QueueKey exclusiveMax, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, RangeComplete[(int)kind].Begin(), inner.RangeCompleteAsync(cell, epoch, kind, inclusiveMin, exclusiveMax, ct));

    public ValueTask<bool> ParkAsync(CellId cell, Epoch epoch, CellQueueKind kind, QueueKey key, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, EnqueueMessageToDLQ.Begin(), inner.ParkAsync(cell, epoch, kind, key, ct));
}

public sealed class MeteredLaneStore(ILaneStore inner, SeyirMetrics metrics) : ILaneStore
{
    private static readonly StoreOp UpdateTaskQueue = new("TaskStore", "UpdateTaskQueue");
    private static readonly StoreOp CreateTasks = new("TaskStore", "CreateTasks");
    private static readonly StoreOp GetTasks = new("TaskStore", "GetTasks");
    private static readonly StoreOp CompleteTasksLessThan = new("TaskStore", "CompleteTasksLessThan");

    public ValueTask<Epoch> AcquireAsync(LaneKey lane, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.Matching, UpdateTaskQueue.Begin(), inner.AcquireAsync(lane, ct));

    public ValueTask<bool> AppendAsync(LaneKey lane, Epoch epoch, IReadOnlyList<LaneTask> tasks, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.Matching, CreateTasks.Begin(), inner.AppendAsync(lane, epoch, tasks, ct));

    public ValueTask<IReadOnlyList<LaneTask>> ReadAsync(LaneKey lane, short subqueue, LaneCursor after, int limit, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.Matching, GetTasks.Begin(), inner.ReadAsync(lane, subqueue, after, limit, ct));

    public ValueTask<bool> CompleteAsync(LaneKey lane, Epoch epoch, IReadOnlyCollection<LaneTaskId> tasks, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.Matching, CompleteTasksLessThan.Begin(), inner.CompleteAsync(lane, epoch, tasks, ct));

    private static readonly StoreOp CountTasks = new("TaskStore", "SeyirCountTasks");

    public ValueTask<long> CountAsync(LaneKey lane, long limit, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.Matching, CountTasks.Begin(), inner.CountAsync(lane, limit, ct));

    public ValueTask<IReadOnlyDictionary<short, long>> CountBySubqueueAsync(LaneKey lane, long limit, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.Matching, CountTasks.Begin(), inner.CountBySubqueueAsync(lane, limit, ct));

    private static readonly StoreOp MaxPass = new("TaskStore", "SeyirGetMaxPass");

    public ValueTask<long> MaxPassAsync(LaneKey lane, short subqueue, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.Matching, MaxPass.Begin(), inner.MaxPassAsync(lane, subqueue, ct));

    private static readonly StoreOp DeleteTaskQueues = new("TaskStore", "SeyirDeleteRealmTaskQueues");

    public ValueTask<int> DeleteRealmAsync(RealmId realm, int limit, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.Matching, DeleteTaskQueues.Begin(), inner.DeleteRealmAsync(realm, limit, ct));
}

public sealed class MeteredMembershipStore(IMembershipStore inner, SeyirMetrics metrics) : IMembershipStore
{
    private static readonly StoreOp UpsertClusterMembership = new("ClusterMetadataStore", "UpsertClusterMembership");
    private static readonly StoreOp GetClusterMembers = new("ClusterMetadataStore", "GetClusterMembers");
    private static readonly StoreOp SeyirLeaveClusterMembership = new("ClusterMetadataStore", "SeyirLeaveClusterMembership");
    private static readonly StoreOp PruneClusterMembership = new("ClusterMetadataStore", "PruneClusterMembership");

    public ValueTask<bool> HeartbeatAsync(MemberHeartbeat heartbeat, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, UpsertClusterMembership.Begin(), inner.HeartbeatAsync(heartbeat, ct));

    public ValueTask<IReadOnlyList<MemberRecord>> ListLiveAsync(CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, GetClusterMembers.Begin(), inner.ListLiveAsync(ct));

    public ValueTask LeaveAsync(string nodeId, Guid sessionId, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, SeyirLeaveClusterMembership.Begin(), inner.LeaveAsync(nodeId, sessionId, ct));

    public ValueTask<int> PruneAsync(TimeSpan expiredFor, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, PruneClusterMembership.Begin(), inner.PruneAsync(expiredFor, ct));
}

public sealed class MeteredClusterSettingsStore(IClusterSettingsStore inner, SeyirMetrics metrics) : IClusterSettingsStore
{
    private static readonly StoreOp SeyirGetOrInitClusterSetting = new("ClusterMetadataStore", "SeyirGetOrInitClusterSetting");
    private static readonly StoreOp SeyirGetClusterSetting = new("ClusterMetadataStore", "SeyirGetClusterSetting");
    private static readonly StoreOp SeyirCompareAndSetClusterSetting = new("ClusterMetadataStore", "SeyirCompareAndSetClusterSetting");

    public ValueTask<string> GetOrInitAsync(string name, string proposed, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, SeyirGetOrInitClusterSetting.Begin(), inner.GetOrInitAsync(name, proposed, ct));

    public ValueTask<string?> GetAsync(string name, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, SeyirGetClusterSetting.Begin(), inner.GetAsync(name, ct));

    public ValueTask<bool> CompareAndSetAsync(string name, string? expected, string value, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, SeyirCompareAndSetClusterSetting.Begin(), inner.CompareAndSetAsync(name, expected, value, ct));
}

/// <summary>Nexus endpoint kayıtları; işlem adları Temporal'ın NexusEndpointManager'ınınkiler.</summary>
public sealed class MeteredNexusEndpointStore(INexusEndpointStore inner, SeyirMetrics metrics) : INexusEndpointStore
{
    private static readonly StoreOp SeyirGetNexusEndpointsVersion = new("NexusEndpointStore", "SeyirGetNexusEndpointsVersion");
    private static readonly StoreOp ListNexusEndpoints = new("NexusEndpointStore", "ListNexusEndpoints");
    private static readonly StoreOp CreateOrUpdateNexusEndpoint = new("NexusEndpointStore", "CreateOrUpdateNexusEndpoint");
    private static readonly StoreOp DeleteNexusEndpoint = new("NexusEndpointStore", "DeleteNexusEndpoint");

    public ValueTask<long> GetVersionAsync(CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.Matching, SeyirGetNexusEndpointsVersion.Begin(), inner.GetVersionAsync(ct));

    public ValueTask<NexusEndpointTable> ListAsync(CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.Matching, ListNexusEndpoints.Begin(), inner.ListAsync(ct));

    public ValueTask<NexusEndpointWrite> CreateAsync(Guid id, string name, Blob data, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.Matching, CreateOrUpdateNexusEndpoint.Begin(), inner.CreateAsync(id, name, data, ct));

    public ValueTask<NexusEndpointWrite> UpdateAsync(Guid id, long expectedVersion, string name, Blob data, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.Matching, CreateOrUpdateNexusEndpoint.Begin(), inner.UpdateAsync(id, expectedVersion, name, data, ct));

    public ValueTask<bool> DeleteAsync(Guid id, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.Matching, DeleteNexusEndpoint.Begin(), inner.DeleteAsync(id, ct));
}

public sealed class MeteredCellLeaseStore(ICellLeaseStore inner, SeyirMetrics metrics) : ICellLeaseStore
{
    private static readonly StoreOp GetOrCreateShard = new("ShardStore", "GetOrCreateShard");
    private static readonly StoreOp UpdateShard = new("ShardStore", "UpdateShard");
    private static readonly StoreOp AssertShardOwnership = new("ShardStore", "AssertShardOwnership");

    public ValueTask<CellLease> GetOrCreateAsync(CellId cell, Func<Blob> initialState, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, GetOrCreateShard.Begin(), inner.GetOrCreateAsync(cell, initialState, ct));

    public ValueTask<LeaseResult> UpdateAsync(CellId cell, Epoch expected, Epoch nextEpoch, Guid owner, Blob state, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, UpdateShard.Begin(), inner.UpdateAsync(cell, expected, nextEpoch, owner, state, ct));

    public ValueTask<LeaseResult> AssertLeaseAsync(CellId cell, Epoch expected, Guid owner, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, AssertShardOwnership.Begin(), inner.AssertLeaseAsync(cell, expected, owner, ct));
}

/// <summary>Görünürlük deposu (Temporal: visibility persistence; işlem adları Temporal'ın visibility manager'ınınkiler).</summary>
public sealed class MeteredCatalogStore(ICatalogStore inner, SeyirMetrics metrics) : ICatalogStore
{
    private static readonly StoreOp UpsertWorkflowExecution = new("VisibilityStore", "UpsertWorkflowExecution", visibility: true);
    private static readonly StoreOp DeleteVisibilityExecution = new("VisibilityStore", "DeleteWorkflowExecution", visibility: true);
    private static readonly StoreOp UpsertWorkflowExecutions = new("VisibilityStore", "SeyirUpsertWorkflowExecutions", visibility: true);

    public ValueTask DeleteExecutionAsync(RealmId realm, Guid runId, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, DeleteVisibilityExecution.Begin(), inner.DeleteExecutionAsync(realm, runId, ct));
    private static readonly StoreOp ListWorkflowExecutions = new("VisibilityStore", "ListWorkflowExecutions", visibility: true);
    private static readonly StoreOp CountWorkflowExecutions = new("VisibilityStore", "CountWorkflowExecutions", visibility: true);

    public ValueTask UpsertAsync(CatalogEntry entry, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, UpsertWorkflowExecution.Begin(), inner.UpsertAsync(entry, ct));

    /// <summary>Toplu yazı tek çağrı sayılır (Temporal'da karşılığı yok).</summary>
    public ValueTask UpsertManyAsync(IReadOnlyList<CatalogEntry> entries, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, UpsertWorkflowExecutions.Begin(), inner.UpsertManyAsync(entries, ct));

    public ValueTask<CatalogPage> ListAsync(CatalogListRequest request, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.Frontend, ListWorkflowExecutions.Begin(), inner.ListAsync(request, ct));

    public ValueTask<CatalogCount> CountAsync(CatalogCountRequest request, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.Frontend, CountWorkflowExecutions.Begin(), inner.CountAsync(request, ct));

    // Takma ad eşlemesi Temporal'da namespace kaydındadır (metadata store); Seyir'de görünürlük deposunun tablosunda.
    private static readonly StoreOp SeyirListSearchAttributes = new("MetadataStore", "SeyirListSearchAttributes");
    private static readonly StoreOp SeyirAddSearchAttributes = new("MetadataStore", "SeyirAddSearchAttributes");
    private static readonly StoreOp SeyirRemoveSearchAttributes = new("MetadataStore", "SeyirRemoveSearchAttributes");

    public ValueTask<IReadOnlyList<SearchAttributeAlias>> ListSearchAttributesAsync(RealmId realm, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.Frontend, SeyirListSearchAttributes.Begin(), inner.ListSearchAttributesAsync(realm, ct));

    public ValueTask<bool> AddSearchAttributesAsync(RealmId realm, IReadOnlyList<SearchAttributeAlias> aliases, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.Frontend, SeyirAddSearchAttributes.Begin(), inner.AddSearchAttributesAsync(realm, aliases, ct));

    public ValueTask RemoveSearchAttributesAsync(RealmId realm, IReadOnlyCollection<string> names, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.Frontend, SeyirRemoveSearchAttributes.Begin(), inner.RemoveSearchAttributesAsync(realm, names, ct));

    private static readonly StoreOp SeyirListSearchAttributeScrubs = new("VisibilityStore", "SeyirListSearchAttributeScrubs");
    private static readonly StoreOp SeyirScrubSearchAttributeColumn = new("VisibilityStore", "SeyirScrubSearchAttributeColumn");

    public ValueTask<IReadOnlyList<SearchAttributeScrub>> ListSearchAttributeScrubsAsync(CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, SeyirListSearchAttributeScrubs.Begin(), inner.ListSearchAttributeScrubsAsync(ct));

    public ValueTask<int> ScrubSearchAttributeColumnAsync(RealmId realm, string column, int limit, TimeSpan settle, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, SeyirScrubSearchAttributeColumn.Begin(),
            inner.ScrubSearchAttributeColumnAsync(realm, column, limit, settle, ct));

    // Temporal metadata store işlemleri.
    private static readonly StoreOp ListNamespaces = new("MetadataStore", "ListNamespaces");
    private static readonly StoreOp CreateNamespace = new("MetadataStore", "CreateNamespace");
    private static readonly StoreOp UpdateNamespace = new("MetadataStore", "UpdateNamespace");

    public ValueTask<IReadOnlyList<NamespaceRecord>> ListNamespacesAsync(CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.Frontend, ListNamespaces.Begin(), inner.ListNamespacesAsync(ct));

    public ValueTask<bool> InsertNamespaceAsync(NamespaceRecord record, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.Frontend, CreateNamespace.Begin(), inner.InsertNamespaceAsync(record, ct));

    public ValueTask<bool> UpdateNamespaceAsync(NamespaceRecord record, long expectedVersion, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.Frontend, UpdateNamespace.Begin(), inner.UpdateNamespaceAsync(record, expectedVersion, ct));

    private static readonly StoreOp SeyirMarkNamespacePurged = new("MetadataStore", "SeyirMarkNamespaceCellPurged");
    private static readonly StoreOp SeyirCountNamespacePurged = new("MetadataStore", "SeyirCountNamespaceCellsPurged");
    private static readonly StoreOp DeleteWorkflowExecutions = new("VisibilityStore", "SeyirDeleteRealmWorkflowExecutions", visibility: true);

    public ValueTask MarkCellPurgedAsync(RealmId realm, CellId cell, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, SeyirMarkNamespacePurged.Begin(), inner.MarkCellPurgedAsync(realm, cell, ct));

    public ValueTask<int> CountPurgedCellsAsync(RealmId realm, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, SeyirCountNamespacePurged.Begin(), inner.CountPurgedCellsAsync(realm, ct));

    public ValueTask<int> DeleteRealmVisibilityAsync(RealmId realm, int limit, CancellationToken ct) =>
        MeteredStores.Track(metrics, SeyirMetrics.History, DeleteWorkflowExecutions.Begin(), inner.DeleteRealmVisibilityAsync(realm, limit, ct));
}
