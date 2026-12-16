using System.Collections.Concurrent;
using System.Text;
using Seyir.Core;
using Seyir.Core.Ports;
using Seyir.Core.Queues;

namespace Seyir.MemoryStore;

/// <summary>
/// Yük testleri için kalıcı olmayan store kümesi. Her cell'in verisi ayrı bir parçada (<see cref="Shard"/>) ve kendi
/// kilidindedir: kira, flow, journal ve cell kuyruğu işlemlerinin hepsi tek bir cell'e dokunur, bu yüzden aynı cell'e
/// gelen işlemler sıralanır, farklı cell'ler birbirini beklemez.
/// </summary>
public sealed class InMemoryStoreSet : ICellLeaseStore, IFlowStore, IJournalStore, ICellQueueStore
{
    private readonly ConcurrentDictionary<CellId, Shard> _shards = new();

    private Shard For(CellId cell) => _shards.GetOrAdd(cell, static _ => new Shard());

    public ValueTask<CellLease> GetOrCreateAsync(CellId cell, Func<Blob> initialState, CancellationToken ct) => For(cell).GetOrCreateAsync(cell, initialState, ct);
    public ValueTask<LeaseResult> UpdateAsync(CellId cell, Epoch expected, Epoch nextEpoch, Guid owner, Blob state, CancellationToken ct) => For(cell).UpdateAsync(cell, expected, nextEpoch, owner, state, ct);
    public ValueTask<LeaseResult> AssertLeaseAsync(CellId cell, Epoch expected, Guid owner, CancellationToken ct) => For(cell).AssertLeaseAsync(cell, expected, owner, ct);
    public ValueTask<CreateFlowResult> CreateAsync(CreateFlowRequest request, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(request);
        return For(request.Cell).CreateAsync(request, ct);
    }
    public ValueTask<FlowWriteOutcome> UpdateAsync(UpdateFlowRequest request, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(request);
        return For(request.Cell).UpdateAsync(request, ct);
    }
    public ValueTask<FlowRecord?> GetAsync(CellId cell, FlowRef flow, CancellationToken ct) => For(cell).GetAsync(cell, flow, ct);
    public ValueTask<IReadOnlyList<FlowRef>> FindStoredAsync(CellId cell, IReadOnlyCollection<FlowRef> flows, CancellationToken ct) => For(cell).FindStoredAsync(cell, flows, ct);
    public ValueTask<CurrentRun?> GetCurrentAsync(CellId cell, RealmId realm, string flowId, CancellationToken ct) => For(cell).GetCurrentAsync(cell, realm, flowId, ct);
    public ValueTask<IReadOnlyList<FlowRunSummary>> ListRunsAsync(CellId cell, FlowRef? after, int limit, CancellationToken ct) => For(cell).ListRunsAsync(cell, after, limit, ct);
    public ValueTask<(FlowWriteOutcome Outcome, int Deleted)> DeleteRealmRunsAsync(DeleteRealmRunsRequest request, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(request);
        return For(request.Cell).DeleteRealmRunsAsync(request, ct);
    }
    public ValueTask<FlowWriteOutcome> DeleteRunAsync(DeleteRunRequest request, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(request);
        return For(request.Cell).DeleteRunAsync(request, ct);
    }
    public ValueTask<int> DeleteJournalTreeAsync(CellId cell, Guid tree, int limit, CancellationToken ct) => For(cell).DeleteJournalTreeAsync(cell, tree, limit, ct);
    public ValueTask<FlowWriteOutcome> EnqueueAsync(CellId cell, Epoch epoch, IReadOnlyList<QueuedTask> tasks, CancellationToken ct) => For(cell).EnqueueAsync(cell, epoch, tasks, ct);
    public ValueTask<JournalTreeScan> ScanOrphanJournalTreesAsync(CellId cell, Guid? after, long writtenBeforeTxn, int limit, CancellationToken ct) => For(cell).ScanOrphanJournalTreesAsync(cell, after, writtenBeforeTxn, limit, ct);
    public ValueTask AppendAsync(JournalAppend append, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(append);
        return For(append.Cell).AppendAsync(append, ct);
    }
    public ValueTask<JournalPage> ReadAsync(JournalRead read, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(read);
        return For(read.Cell).ReadAsync(read, ct);
    }
    public ValueTask<QueuePage> ReadAsync(CellId cell, CellQueueKind kind, QueueKey inclusiveMin, QueueKey exclusiveMax, int batchSize, CancellationToken ct) => For(cell).ReadAsync(cell, kind, inclusiveMin, exclusiveMax, batchSize, ct);
    public ValueTask<bool> RangeCompleteAsync(CellId cell, Epoch epoch, CellQueueKind kind, QueueKey inclusiveMin, QueueKey exclusiveMax, CancellationToken ct) => For(cell).RangeCompleteAsync(cell, epoch, kind, inclusiveMin, exclusiveMax, ct);
    public ValueTask<bool> ParkAsync(CellId cell, Epoch epoch, CellQueueKind kind, QueueKey key, CancellationToken ct) => For(cell).ParkAsync(cell, epoch, kind, key, ct);

    /// <summary>Tek bir cell'in verisi ve kilidi. Anahtarlardaki <see cref="CellId"/> parçada hep aynıdır.</summary>
    private sealed class Shard
    {
        private readonly Lock _gate = new();
        private readonly Dictionary<CellId, CellLease> _leases = new();
        private readonly Dictionary<(CellId Cell, FlowRef Flow), FlowRecord> _runs = new();
        private readonly Dictionary<(CellId Cell, RealmId Realm, string FlowId), CurrentRun> _current = new();
        private readonly Dictionary<(CellId Cell, Guid Tree, Guid Branch, long Node, long Txn), JournalAppend> _journal = new();
        private readonly Dictionary<(CellId Cell, Guid Tree, Guid Branch), List<JournalAppend>> _branches = new();
        private readonly Dictionary<(CellId Cell, CellQueueKind Kind, QueueKey Key), Blob> _queue = new();
        private readonly Dictionary<(CellId Cell, CellQueueKind Kind), SortedSet<QueueKey>> _queueKeys = new();
        private readonly Dictionary<(CellId Cell, Guid Tree), JournalTreeIndex> _trees = new();
        private readonly Dictionary<CellId, SortedSet<Guid>> _cellTrees = new();
        private readonly Dictionary<(CellId Cell, Guid Tree), int> _treeRefs = new();
        private static readonly Comparer<Guid> GuidComparer = Comparer<Guid>.Create(CompareGuid);
        private static readonly Guid MaxGuid = new("ffffffff-ffff-ffff-ffff-ffffffffffff");

        private sealed class JournalTreeIndex
        {
            public readonly HashSet<(Guid Branch, long Node, long Txn)> Nodes = new();
            public readonly Dictionary<long, int> TxnCounts = new();
            public readonly SortedSet<long> Txns = new();
        }

        public ValueTask<CellLease> GetOrCreateAsync(CellId cell, Func<Blob> initialState, CancellationToken ct)
        {
            ArgumentNullException.ThrowIfNull(initialState);
            lock (_gate)
            {
                ct.ThrowIfCancellationRequested();
                if (!_leases.TryGetValue(cell, out var lease))
                {
                    lease = new CellLease(cell, new Epoch(0), Guid.Empty, Copy(initialState()));
                    _leases.Add(cell, lease);
                }
                return ValueTask.FromResult(lease with { State = Copy(lease.State) });
            }
        }

        public ValueTask<LeaseResult> UpdateAsync(CellId cell, Epoch expected, Epoch nextEpoch, Guid owner, Blob state, CancellationToken ct)
        {
            lock (_gate)
            {
                ct.ThrowIfCancellationRequested();
                if (!_leases.TryGetValue(cell, out var lease) || lease.Epoch != expected)
                {
                    return ValueTask.FromResult(LeaseResult.Lost(_leases.TryGetValue(cell, out lease) ? lease.Epoch : new Epoch(-1)));
                }
                _leases[cell] = new CellLease(cell, nextEpoch, owner, Copy(state));
                return ValueTask.FromResult(LeaseResult.Held(nextEpoch));
            }
        }

        public ValueTask<LeaseResult> AssertLeaseAsync(CellId cell, Epoch expected, Guid owner, CancellationToken ct)
        {
            lock (_gate)
            {
                ct.ThrowIfCancellationRequested();
                bool exists = _leases.TryGetValue(cell, out var lease);
                return ValueTask.FromResult(exists && lease.Epoch == expected && lease.Owner == owner
                    ? LeaseResult.Held(expected) : LeaseResult.Lost(exists ? lease.Epoch : new Epoch(-1)));
            }
        }

        public ValueTask<CreateFlowResult> CreateAsync(CreateFlowRequest request, CancellationToken ct)
        {
            ArgumentNullException.ThrowIfNull(request);
            request.Validate();
            lock (_gate)
            {
                ct.ThrowIfCancellationRequested();
                if (!HasEpoch(request.Cell, request.Epoch)) return ValueTask.FromResult(CreateFlowResult.LeaseLost);
                var snapshot = request.Snapshot;
                var currentKey = CurrentKey(request.Cell, snapshot.Flow);
                _current.TryGetValue(currentKey, out var current);
                bool allowed = request.Mode switch
                {
                    FlowCreateMode.BrandNew => current is null,
                    FlowCreateMode.ReplaceClosed => current is { Status: FlowRunStatus.Closed } && current.RunId == request.PreviousRunId,
                    _ => throw new ArgumentOutOfRangeException(nameof(request), request.Mode, "Unknown create mode."),
                };
                if (!allowed) return ValueTask.FromResult(new CreateFlowResult(FlowWriteOutcome.ConditionFailed, current));
                if (_runs.ContainsKey((request.Cell, snapshot.Flow))) throw new InvalidOperationException("Flow run already exists.");
                var nodes = PrepareJournal(request.Journal);
                var tasks = PrepareTasks(request.Cell, snapshot.Tasks);
                var copy = CopySnapshot(snapshot);
                CommitJournal(nodes);
                CommitTasks(tasks);
                _runs.Add((request.Cell, snapshot.Flow), new FlowRecord(copy, []));
                AddTreeRef(request.Cell, copy.JournalTreeId);
                _current[currentKey] = ToCurrent(copy);
                return ValueTask.FromResult(CreateFlowResult.Committed);
            }
        }

        public ValueTask<FlowWriteOutcome> UpdateAsync(UpdateFlowRequest request, CancellationToken ct)
        {
            ArgumentNullException.ThrowIfNull(request);
            request.Validate();
            lock (_gate)
            {
                ct.ThrowIfCancellationRequested();
                if (!HasEpoch(request.Cell, request.Epoch)) return ValueTask.FromResult(FlowWriteOutcome.LeaseLost);
                var m = request.Mutation;
                var runKey = (request.Cell, m.Flow);
                if (!_runs.TryGetValue(runKey, out var record) || record.Snapshot.StateVersion != m.ExpectedStateVersion)
                    return ValueTask.FromResult(FlowWriteOutcome.ConditionFailed);
                var currentKey = CurrentKey(request.Cell, m.Flow);
                _current.TryGetValue(currentKey, out var current);
                bool isCurrent = current is not null && current.RunId == m.Flow.RunId;
                if (isCurrent != (request.Mode == FlowUpdateMode.UpdateCurrent)) return ValueTask.FromResult(FlowWriteOutcome.ConditionFailed);
                if (request.NewRunBase is { } baseFlow && !_runs.ContainsKey((request.Cell, baseFlow)))
                    return ValueTask.FromResult(FlowWriteOutcome.ConditionFailed);
                if (request.NewRun is { } next && _runs.ContainsKey((request.Cell, next.Flow)))
                    throw new InvalidOperationException("Flow run already exists.");

                var nodes = PrepareJournal(request.Journal);
                var tasks = PrepareTasks(request.Cell, m.Tasks.Concat(request.NewRun?.Tasks ?? []));
                var steps = CopyMap(record.Snapshot.Steps);
                var inputs = CopyMap(record.Snapshot.StepInputs);
                var alarms = CopyMap(record.Snapshot.Alarms);
                var links = CopyMap(record.Snapshot.Links);
                foreach (var key in m.DeleteSteps) { steps.Remove(key); inputs.Remove(key); }
                foreach (var key in m.DeleteAlarms) alarms.Remove(key);
                foreach (var key in m.DeleteLinks) links.Remove(key);
                Upsert(steps, m.UpsertSteps);
                Upsert(inputs, m.UpsertStepInputs);
                Upsert(alarms, m.UpsertAlarms);
                Upsert(links, m.UpsertLinks);
                var nexus = CopyMap(record.Snapshot.NexusOperations);
                foreach (var key in m.DeleteNexusOperations) nexus.Remove(key);
                Upsert(nexus, m.UpsertNexusOperations);
                var callbacks = CopyMap(record.Snapshot.Callbacks);
                Upsert(callbacks, m.UpsertCallbacks);
                var inbox = m.ClearInbox ? new List<Blob>() : record.Inbox.ToList();
                if (m.AppendInbox is { } append) inbox.Add(Copy(append));
                var updated = record.Snapshot with
                {
                    Status = m.Status, ExecutionStatus = m.ExecutionStatus, StateVersion = m.ExpectedStateVersion + 1,
                    NextEntryId = m.NextEntryId, LastWriteVersion = m.LastWriteVersion, Info = Copy(m.Info),
                    Steps = steps, StepInputs = inputs, Alarms = alarms, Links = links, NexusOperations = nexus, Callbacks = callbacks,
                };
                var newRun = request.NewRun is null ? null : CopySnapshot(request.NewRun);
                CommitJournal(nodes);
                CommitTasks(tasks);
                _runs[runKey] = new FlowRecord(updated, inbox);
                if (newRun is not null)
                {
                    _runs.Add((request.Cell, newRun.Flow), new FlowRecord(newRun, []));
                    AddTreeRef(request.Cell, newRun.JournalTreeId);
                    _current[currentKey] = ToCurrent(newRun);
                }
                else if (isCurrent)
                {
                    _current[currentKey] = current! with { Status = m.Status, ExecutionStatus = m.ExecutionStatus, LastWriteVersion = m.LastWriteVersion };
                }
                return ValueTask.FromResult(FlowWriteOutcome.Committed);
            }
        }

        public ValueTask<FlowRecord?> GetAsync(CellId cell, FlowRef flow, CancellationToken ct)
        {
            lock (_gate)
            {
                ct.ThrowIfCancellationRequested();
                return ValueTask.FromResult(_runs.TryGetValue((cell, flow), out var record)
                    ? new FlowRecord(CopySnapshot(record.Snapshot), record.Inbox.Select(Copy).ToArray()) : null);
            }
        }

        public ValueTask<IReadOnlyList<FlowRef>> FindStoredAsync(CellId cell, IReadOnlyCollection<FlowRef> flows, CancellationToken ct)
        {
            ArgumentNullException.ThrowIfNull(flows);
            lock (_gate)
            {
                ct.ThrowIfCancellationRequested();
                return ValueTask.FromResult<IReadOnlyList<FlowRef>>(flows.Where(f => _runs.ContainsKey((cell, f))).ToArray());
            }
        }

        public ValueTask<CurrentRun?> GetCurrentAsync(CellId cell, RealmId realm, string flowId, CancellationToken ct)
        {
            lock (_gate)
            {
                ct.ThrowIfCancellationRequested();
                return ValueTask.FromResult(_current.GetValueOrDefault((cell, realm, flowId)));
            }
        }

        public ValueTask<IReadOnlyList<FlowRunSummary>> ListRunsAsync(CellId cell, FlowRef? after, int limit, CancellationToken ct)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
            lock (_gate)
            {
                ct.ThrowIfCancellationRequested();
                var runs = _runs.Where(x => x.Key.Cell == cell && (after is null || CompareFlow(x.Key.Flow, after.Value) > 0))
                    .OrderBy(x => x.Key.Flow, Comparer<FlowRef>.Create(CompareFlow)).Take(limit)
                    .Select(x => new FlowRunSummary(x.Key.Flow, x.Value.Snapshot.StateVersion, x.Value.Snapshot.NextEntryId, Copy(x.Value.Snapshot.Info))).ToArray();
                return ValueTask.FromResult<IReadOnlyList<FlowRunSummary>>(runs);
            }
        }

        public ValueTask<(FlowWriteOutcome Outcome, int Deleted)> DeleteRealmRunsAsync(DeleteRealmRunsRequest request, CancellationToken ct)
        {
            ArgumentNullException.ThrowIfNull(request);
            ArgumentOutOfRangeException.ThrowIfLessThan(request.Limit, 1);
            ArgumentOutOfRangeException.ThrowIfLessThan(request.JournalNodeLimit, 1);
            lock (_gate)
            {
                ct.ThrowIfCancellationRequested();
                if (!HasEpoch(request.Cell, request.Epoch)) return ValueTask.FromResult((FlowWriteOutcome.LeaseLost, 0));
                var runs = _runs.Where(x => x.Key.Cell == request.Cell && x.Key.Flow.Realm == request.Realm).Take(request.Limit).ToArray();
                int nodes = 0;
                foreach (var tree in runs.Select(x => x.Value.Snapshot.JournalTreeId).Distinct())
                {
                    nodes += DeleteNodes(request.Cell, tree, request.JournalNodeLimit - nodes);
                    if (nodes >= request.JournalNodeLimit) return ValueTask.FromResult((FlowWriteOutcome.Committed, nodes));
                }
                foreach (var run in runs) RemoveRun(request.Cell, run.Key.Flow);
                return ValueTask.FromResult((FlowWriteOutcome.Committed, nodes + runs.Length));
            }
        }

        public ValueTask<FlowWriteOutcome> DeleteRunAsync(DeleteRunRequest request, CancellationToken ct)
        {
            ArgumentNullException.ThrowIfNull(request);
            lock (_gate)
            {
                ct.ThrowIfCancellationRequested();
                if (!HasEpoch(request.Cell, request.Epoch)) return ValueTask.FromResult(FlowWriteOutcome.LeaseLost);
                if (!_runs.TryGetValue((request.Cell, request.Flow), out var run) || run.Snapshot.StateVersion != request.ExpectedStateVersion)
                    return ValueTask.FromResult(FlowWriteOutcome.ConditionFailed);
                var tasks = PrepareTasks(request.Cell, request.Tasks);
                RemoveRun(request.Cell, request.Flow);
                CommitTasks(tasks);
                return ValueTask.FromResult(FlowWriteOutcome.Committed);
            }
        }

        public ValueTask<int> DeleteJournalTreeAsync(CellId cell, Guid tree, int limit, CancellationToken ct)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
            lock (_gate)
            {
                ct.ThrowIfCancellationRequested();
                return ValueTask.FromResult(TreeUsed(cell, tree) ? 0 : DeleteNodes(cell, tree, limit));
            }
        }

        public ValueTask<FlowWriteOutcome> EnqueueAsync(CellId cell, Epoch epoch, IReadOnlyList<QueuedTask> tasks, CancellationToken ct)
        {
            ArgumentNullException.ThrowIfNull(tasks);
            lock (_gate)
            {
                ct.ThrowIfCancellationRequested();
                if (!HasEpoch(cell, epoch)) return ValueTask.FromResult(FlowWriteOutcome.LeaseLost);
                CommitTasks(PrepareTasks(cell, tasks));
                return ValueTask.FromResult(FlowWriteOutcome.Committed);
            }
        }

        public ValueTask<JournalTreeScan> ScanOrphanJournalTreesAsync(CellId cell, Guid? after, long writtenBeforeTxn, int limit, CancellationToken ct)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
            lock (_gate)
            {
                ct.ThrowIfCancellationRequested();
                var lower = after ?? Guid.Empty;
                var trees = _cellTrees.TryGetValue(cell, out var index)
                    ? index.GetViewBetween(lower, MaxGuid).Where(tree => CompareGuid(tree, lower) > 0).Take(limit).ToArray()
                    : [];
                var orphans = trees.Where(tree => !TreeUsed(cell, tree) && _trees[(cell, tree)].Txns.Max < writtenBeforeTxn).ToArray();
                return ValueTask.FromResult(new JournalTreeScan(orphans, trees.Length == limit ? trees[^1] : null));
            }
        }

        public ValueTask AppendAsync(JournalAppend append, CancellationToken ct)
        {
            ArgumentNullException.ThrowIfNull(append);
            lock (_gate)
            {
                ct.ThrowIfCancellationRequested();
                CommitJournal(PrepareJournal([append]));
                return ValueTask.CompletedTask;
            }
        }

        public ValueTask<JournalPage> ReadAsync(JournalRead read, CancellationToken ct)
        {
            ArgumentNullException.ThrowIfNull(read);
            ArgumentOutOfRangeException.ThrowIfLessThan(read.PageSize, 1);
            lock (_gate)
            {
                ct.ThrowIfCancellationRequested();
                var branch = _branches.GetValueOrDefault((read.Cell, read.TreeId, read.BranchId)) ?? [];
                var all = branch.Where(x => x.NodeId >= read.MinNodeId && x.NodeId < read.ExclusiveMaxNodeId)
                    .OrderBy(x => x.NodeId).ThenByDescending(x => x.TxnId)
                    .Select(x => new JournalRow(x.NodeId, x.TxnId, x.PrevTxnId, Copy(x.Events))).ToArray();
                int limit = JournalPaging.RawLimit(read);
                var rows = all.Take(limit).ToList();
                bool full = rows.Count >= limit;
                if (JournalPaging.NeedsWholeNode(rows, read))
                {
                    long node = rows[0].NodeId;
                    var whole = all.TakeWhile(x => x.NodeId == node);
                    var rest = all.SkipWhile(x => x.NodeId == node).Take(limit).ToArray();
                    rows = whole.Concat(rest).ToList();
                    full = rest.Length >= limit;
                }
                return ValueTask.FromResult(JournalPaging.Page(rows, full, read));
            }
        }

        public ValueTask<QueuePage> ReadAsync(CellId cell, CellQueueKind kind, QueueKey inclusiveMin, QueueKey exclusiveMax, int batchSize, CancellationToken ct)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(batchSize, 1);
            lock (_gate)
            {
                ct.ThrowIfCancellationRequested();
                var keys = QueueKeysInRange(cell, kind, inclusiveMin, exclusiveMax)
                    .Take(batchSize == int.MaxValue ? int.MaxValue : batchSize + 1).ToArray();
                var tasks = keys.Take(batchSize).Select(key => new QueuedTask(kind, key, Copy(_queue[(cell, kind, key)]))).ToArray();
                return ValueTask.FromResult(new QueuePage(tasks, keys.Length > batchSize ? keys[batchSize] : null));
            }
        }

        public ValueTask<bool> RangeCompleteAsync(CellId cell, Epoch epoch, CellQueueKind kind, QueueKey inclusiveMin, QueueKey exclusiveMax, CancellationToken ct)
        {
            QueueRange.Validate(inclusiveMin, exclusiveMax);
            lock (_gate)
            {
                ct.ThrowIfCancellationRequested();
                if (!HasEpoch(cell, epoch)) return ValueTask.FromResult(false);
                foreach (var key in QueueKeysInRange(cell, kind, inclusiveMin, exclusiveMax).ToArray()) RemoveTask(cell, kind, key);
                return ValueTask.FromResult(true);
            }
        }

        public ValueTask<bool> ParkAsync(CellId cell, Epoch epoch, CellQueueKind kind, QueueKey key, CancellationToken ct)
        {
            lock (_gate)
            {
                ct.ThrowIfCancellationRequested();
                if (!HasEpoch(cell, epoch)) return ValueTask.FromResult(false);
                var parked = ParkedQueueKind.Of(kind);
                if (parked != kind && _queue.TryGetValue((cell, kind, key), out var payload))
                {
                    RemoveTask(cell, kind, key);
                    if (!_queue.ContainsKey((cell, parked, key))) AddTask(cell, parked, key, payload);
                }
                return ValueTask.FromResult(true);
            }
        }

        private bool HasEpoch(CellId cell, Epoch epoch) => _leases.TryGetValue(cell, out var lease) && lease.Epoch == epoch;
        private bool TreeUsed(CellId cell, Guid tree) => _treeRefs.ContainsKey((cell, tree));
        private static (CellId, RealmId, string) CurrentKey(CellId cell, FlowRef flow) => (cell, flow.Realm, flow.FlowId);
        private static CurrentRun ToCurrent(FlowSnapshot s) => new(s.Flow.RunId, s.CreateRequestId, s.Status, s.ExecutionStatus, s.StartTime, s.LastWriteVersion);
        private static Blob Copy(Blob blob) => new(blob.Data.ToArray(), blob.Format);
        private static Dictionary<TKey, Blob> CopyMap<TKey>(IReadOnlyDictionary<TKey, Blob> map) where TKey : notnull => map.ToDictionary(x => x.Key, x => Copy(x.Value));
        private static void Upsert<TKey>(Dictionary<TKey, Blob> target, IReadOnlyDictionary<TKey, Blob> source) where TKey : notnull
        {
            foreach (var (key, value) in source) target[key] = Copy(value);
        }
        private static FlowSnapshot CopySnapshot(FlowSnapshot snapshot) => snapshot with
        {
            Info = Copy(snapshot.Info), Steps = CopyMap(snapshot.Steps), StepInputs = CopyMap(snapshot.StepInputs),
            Alarms = CopyMap(snapshot.Alarms), Links = CopyMap(snapshot.Links), NexusOperations = CopyMap(snapshot.NexusOperations),
        Callbacks = CopyMap(snapshot.Callbacks), Tasks = [],
        };
        private static int CompareGuid(Guid a, Guid b)
        {
            Span<byte> left = stackalloc byte[16];
            Span<byte> right = stackalloc byte[16];
            a.TryWriteBytes(left);
            b.TryWriteBytes(right);
            return left.SequenceCompareTo(right);
        }
        private static int CompareFlow(FlowRef a, FlowRef b)
        {
            int c = CompareGuid(a.Realm.Value, b.Realm.Value);
            if (c != 0) return c;
            c = Encoding.UTF8.GetBytes(a.FlowId).AsSpan().SequenceCompareTo(Encoding.UTF8.GetBytes(b.FlowId));
            return c != 0 ? c : CompareGuid(a.RunId, b.RunId);
        }
        private void RemoveRun(CellId cell, FlowRef flow)
        {
            if (_runs.Remove((cell, flow), out var run))
            {
                var treeKey = (cell, run.Snapshot.JournalTreeId);
                if (_treeRefs[treeKey] == 1) _treeRefs.Remove(treeKey);
                else _treeRefs[treeKey]--;
            }
            var key = CurrentKey(cell, flow);
            if (_current.TryGetValue(key, out var current) && current.RunId == flow.RunId) _current.Remove(key);
        }
        private void AddTreeRef(CellId cell, Guid tree)
        {
            var key = (cell, tree);
            _treeRefs[key] = _treeRefs.GetValueOrDefault(key) + 1;
        }
        private int DeleteNodes(CellId cell, Guid tree, int limit)
        {
            if (limit <= 0 || !_trees.TryGetValue((cell, tree), out var index)) return 0;
            var keys = index.Nodes.Take(limit).ToArray();
            foreach (var node in keys)
            {
                var key = (Cell: cell, Tree: tree, node.Branch, node.Node, node.Txn);
                var branchKey = (cell, tree, node.Branch);
                var branch = _branches[branchKey];
                branch.Remove(_journal[key]);
                if (branch.Count == 0) _branches.Remove(branchKey);
                _journal.Remove(key);
                index.Nodes.Remove(node);
                if (index.TxnCounts[node.Txn] == 1)
                {
                    index.TxnCounts.Remove(node.Txn);
                    index.Txns.Remove(node.Txn);
                }
                else index.TxnCounts[node.Txn]--;
            }
            if (index.Nodes.Count == 0)
            {
                _trees.Remove((cell, tree));
                var cellTrees = _cellTrees[cell];
                cellTrees.Remove(tree);
                if (cellTrees.Count == 0) _cellTrees.Remove(cell);
            }
            return keys.Length;
        }
        private Dictionary<(CellId Cell, Guid Tree, Guid Branch, long Node, long Txn), JournalAppend> PrepareJournal(IEnumerable<JournalAppend> appends)
        {
            var prepared = new Dictionary<(CellId, Guid, Guid, long, long), JournalAppend>();
            foreach (var append in appends)
            {
                var key = (append.Cell, append.TreeId, append.BranchId, append.NodeId, append.TxnId);
                if (_journal.TryGetValue(key, out var existing) || prepared.TryGetValue(key, out existing))
                {
                    if (existing.PrevTxnId != append.PrevTxnId || !existing.Events.Data.Span.SequenceEqual(append.Events.Data.Span))
                        throw new JournalConflictException($"Journal node {append.NodeId}/{append.TxnId} already exists with different content.");
                }
                else prepared.Add(key, append with { Events = Copy(append.Events) });
            }
            return prepared;
        }
        private void CommitJournal(Dictionary<(CellId Cell, Guid Tree, Guid Branch, long Node, long Txn), JournalAppend> nodes)
        {
            foreach (var (key, value) in nodes)
            {
                _journal.Add(key, value);
                var branchKey = (key.Cell, key.Tree, key.Branch);
                if (!_branches.TryGetValue(branchKey, out var branch)) _branches.Add(branchKey, branch = []);
                branch.Add(value);
                var treeKey = (key.Cell, key.Tree);
                if (!_trees.TryGetValue(treeKey, out var tree))
                {
                    _trees.Add(treeKey, tree = new JournalTreeIndex());
                    if (!_cellTrees.TryGetValue(key.Cell, out var cellTrees)) _cellTrees.Add(key.Cell, cellTrees = new SortedSet<Guid>(GuidComparer));
                    cellTrees.Add(key.Tree);
                }
                tree.Nodes.Add((key.Branch, key.Node, key.Txn));
                tree.TxnCounts[key.Txn] = tree.TxnCounts.GetValueOrDefault(key.Txn) + 1;
                tree.Txns.Add(key.Txn);
            }
        }
        private Dictionary<(CellId Cell, CellQueueKind Kind, QueueKey Key), Blob> PrepareTasks(CellId cell, IEnumerable<QueuedTask> tasks)
        {
            var prepared = new Dictionary<(CellId, CellQueueKind, QueueKey), Blob>();
            foreach (var task in tasks)
            {
                var key = (cell, task.Kind, task.Key);
                if (_queue.ContainsKey(key) || !prepared.TryAdd(key, Copy(task.Payload))) throw new InvalidOperationException("Queue task already exists.");
            }
            return prepared;
        }
        private void CommitTasks(Dictionary<(CellId Cell, CellQueueKind Kind, QueueKey Key), Blob> tasks)
        {
            foreach (var (key, value) in tasks) AddTask(key.Cell, key.Kind, key.Key, value);
        }
        private void AddTask(CellId cell, CellQueueKind kind, QueueKey key, Blob payload)
        {
            _queue.Add((cell, kind, key), payload);
            if (!_queueKeys.TryGetValue((cell, kind), out var keys)) _queueKeys.Add((cell, kind), keys = new SortedSet<QueueKey>());
            keys.Add(key);
        }
        private void RemoveTask(CellId cell, CellQueueKind kind, QueueKey key)
        {
            _queue.Remove((cell, kind, key));
            var keys = _queueKeys[(cell, kind)];
            keys.Remove(key);
            if (keys.Count == 0) _queueKeys.Remove((cell, kind));
        }
        private IEnumerable<QueueKey> QueueKeysInRange(CellId cell, CellQueueKind kind, QueueKey inclusiveMin, QueueKey exclusiveMax)
        {
            if (inclusiveMin >= exclusiveMax || !_queueKeys.TryGetValue((cell, kind), out var keys)) return [];
            return keys.GetViewBetween(inclusiveMin, exclusiveMax).TakeWhile(key => key < exclusiveMax);
        }
    }
}
