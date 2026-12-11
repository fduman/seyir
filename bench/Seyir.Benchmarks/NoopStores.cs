using Seyir.Core;
using Seyir.Core.Ports;

namespace Seyir.Benchmarks;

/// <summary>Her yazıyı kabul eden, hiçbir şey saklamayan store'lar: ölçüme yalnızca motor ve çekirdek girsin.</summary>
internal sealed class NoopLeaseStore : ICellLeaseStore
{
    public ValueTask<CellLease> GetOrCreateAsync(CellId cell, Func<Blob> initialState, CancellationToken ct) =>
        ValueTask.FromResult(new CellLease(cell, new Epoch(0), Guid.Empty, initialState()));

    public ValueTask<LeaseResult> UpdateAsync(CellId cell, Epoch expected, Epoch next, Guid owner, Blob state, CancellationToken ct) =>
        ValueTask.FromResult(LeaseResult.Held(next));

    public ValueTask<LeaseResult> AssertLeaseAsync(CellId cell, Epoch expected, Guid owner, CancellationToken ct) =>
        ValueTask.FromResult(LeaseResult.Held(expected));
}

/// <summary>Flow yazılarını kabul eder; okumalar boştur (motor flow'u önbellekten kullanır).</summary>
internal sealed class NoopFlowStore : IFlowStore
{
    public ValueTask<CreateFlowResult> CreateAsync(CreateFlowRequest request, CancellationToken ct) =>
        ValueTask.FromResult(new CreateFlowResult(FlowWriteOutcome.Committed, null));

    public ValueTask<FlowWriteOutcome> UpdateAsync(UpdateFlowRequest request, CancellationToken ct) =>
        ValueTask.FromResult(FlowWriteOutcome.Committed);

    public ValueTask<FlowRecord?> GetAsync(CellId cell, FlowRef flow, CancellationToken ct) => ValueTask.FromResult<FlowRecord?>(null);

    public ValueTask<IReadOnlyList<FlowRef>> FindStoredAsync(CellId cell, IReadOnlyCollection<FlowRef> flows, CancellationToken ct) =>
        ValueTask.FromResult<IReadOnlyList<FlowRef>>([]);

    public ValueTask<CurrentRun?> GetCurrentAsync(CellId cell, RealmId realm, string flowId, CancellationToken ct) =>
        ValueTask.FromResult<CurrentRun?>(null);

    public ValueTask<IReadOnlyList<FlowRunSummary>> ListRunsAsync(CellId cell, FlowRef? after, int limit, CancellationToken ct) =>
        ValueTask.FromResult<IReadOnlyList<FlowRunSummary>>([]);

    public ValueTask<(FlowWriteOutcome Outcome, int Deleted)> DeleteRealmRunsAsync(DeleteRealmRunsRequest request, CancellationToken ct) =>
        ValueTask.FromResult((FlowWriteOutcome.Committed, 0));

    public ValueTask<FlowWriteOutcome> DeleteRunAsync(DeleteRunRequest request, CancellationToken ct) =>
        ValueTask.FromResult(FlowWriteOutcome.Committed);

    public ValueTask<int> DeleteJournalTreeAsync(CellId cell, Guid tree, int limit, CancellationToken ct) => ValueTask.FromResult(0);

    public ValueTask<FlowWriteOutcome> EnqueueAsync(CellId cell, Epoch epoch, IReadOnlyList<QueuedTask> tasks, CancellationToken ct) =>
        ValueTask.FromResult(FlowWriteOutcome.Committed);

    public ValueTask<JournalTreeScan> ScanOrphanJournalTreesAsync(CellId cell, Guid? after, long writtenBeforeTxn, int limit, CancellationToken ct) =>
        ValueTask.FromResult(new JournalTreeScan([], null));
}

internal sealed class NoopJournalStore : IJournalStore
{
    public ValueTask AppendAsync(JournalAppend append, CancellationToken ct) => ValueTask.CompletedTask;

    public ValueTask<JournalPage> ReadAsync(JournalRead read, CancellationToken ct) =>
        ValueTask.FromResult(new JournalPage([], JournalPageStatus.Complete, null));
}
