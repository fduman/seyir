using Seyir.Core;
using Seyir.Core.Ports;
using Seyir.Core.Queues;

namespace Seyir.Persistence.Conformance;

/// <summary>Bir adapter'ın bütün store'ları; sözleşme testleri aynı veritabanı üzerinde birlikte çalışır.</summary>
public sealed record StoreSet(ICellLeaseStore Leases, IFlowStore Flows, IJournalStore Journal, ICellQueueStore Queue);

/// <summary>
/// Flow, journal ve kuyruk store'larının sözleşmesi. Doğruluk kuralı 4 (tek transaction, epoch fence) ve
/// Mongo plugin dersleri (gelen kutusu ekleme, sınırsız aralık reddi) burada sınanır. Yeni adapter yalnızca
/// <see cref="CreateStoresAsync"/>'i uygular.
/// </summary>
public abstract class StoreSetContract : IAsyncLifetime
{
    protected static readonly CellId Cell = new(3);
    protected static readonly RealmId Realm = new(Guid.Parse("11111111-2222-3333-4444-555555555555"));
    private static readonly BlobFormat Pb = new(BlobFormat.Protobuf, 1);

    protected StoreSet Stores { get; private set; } = null!;
    protected Epoch Epoch { get; private set; }

    protected abstract Task<StoreSet> CreateStoresAsync();

    public async ValueTask InitializeAsync()
    {
        Stores = await CreateStoresAsync();
        await Stores.Leases.GetOrCreateAsync(Cell, () => B(), Ct);
        await Stores.Leases.UpdateAsync(Cell, new Epoch(0), new Epoch(1), Guid.NewGuid(), B(), Ct);
        Epoch = new Epoch(1);
    }

    public virtual ValueTask DisposeAsync() => ValueTask.CompletedTask;

    // ---------- Flow store ----------

    [Fact]
    public async Task Create_then_get_round_trips_state_parts_and_current()
    {
        var snap = Snapshot("order-1", steps: new() { [5] = B(5) }, alarms: new() { ["t1"] = B(7) });
        Assert.Equal(FlowWriteOutcome.Committed, (await Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.BrandNew, snap), Ct)).Outcome);

        var record = await Stores.Flows.GetAsync(Cell, snap.Flow, Ct);
        Assert.NotNull(record);
        Assert.Equal(1, record.Snapshot.StateVersion);
        Assert.Equal(snap.Info.Data.ToArray(), record.Snapshot.Info.Data.ToArray());
        Assert.Equal(new byte[] { 5 }, record.Snapshot.Steps[5].Data.ToArray());
        Assert.Equal(new byte[] { 7 }, record.Snapshot.Alarms["t1"].Data.ToArray());
        Assert.Empty(record.Inbox);

        var current = await Stores.Flows.GetCurrentAsync(Cell, Realm, "order-1", Ct);
        Assert.Equal(snap.Flow.RunId, current!.RunId);
        Assert.Equal("req-order-1", current.CreateRequestId);
        Assert.Equal(FlowRunStatus.Running, current.Status);
        Assert.Equal(1, current.ExecutionStatus);
        Assert.Equal(StartedAt, current.StartTime);
    }

    [Fact]
    public async Task Concurrent_brand_new_creates_have_exactly_one_winner()
    {
        // Fable 1a K1: iki eşzamanlı BrandNew'in ikisi de Committed alıp current'ı ezmemeli.
        var attempts = Enumerable.Range(0, 6).Select(_ => Snapshot("race")).ToArray();
        var results = await Task.WhenAll(attempts.Select(s =>
            Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.BrandNew, s), Ct).AsTask()));

        var winners = attempts.Where((_, i) => results[i].Outcome == FlowWriteOutcome.Committed).ToArray();
        Assert.Single(winners);
        Assert.Equal(winners[0].Flow.RunId, (await Stores.Flows.GetCurrentAsync(Cell, Realm, "race", Ct))!.RunId);
        Assert.All(results.Where(r => r.Outcome != FlowWriteOutcome.Committed), r =>
        {
            Assert.Equal(FlowWriteOutcome.ConditionFailed, r.Outcome);
            Assert.Equal(winners[0].Flow.RunId, r.Existing!.RunId);
        });
    }

    [Fact]
    public async Task Create_with_stale_epoch_writes_nothing()
    {
        await Stores.Leases.UpdateAsync(Cell, Epoch, Epoch.Next(), Guid.NewGuid(), B(), Ct);
        var result = await Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.BrandNew, Snapshot("stale-create")), Ct);
        Assert.Equal(FlowWriteOutcome.LeaseLost, result.Outcome);
        Assert.Null(await Stores.Flows.GetCurrentAsync(Cell, Realm, "stale-create", Ct));
    }

    [Fact]
    public async Task Second_brand_new_create_fails_and_reports_the_existing_run()
    {
        var first = Snapshot("dup");
        await Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.BrandNew, first), Ct);

        var result = await Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.BrandNew, Snapshot("dup")), Ct);
        Assert.Equal(FlowWriteOutcome.ConditionFailed, result.Outcome);
        Assert.Equal(first.Flow.RunId, result.Existing!.RunId);
        Assert.Equal("req-dup", result.Existing.CreateRequestId);
    }

    [Fact]
    public async Task Repeating_a_committed_create_fails_its_condition_without_an_error()
    {
        // Sonucu belirsiz başlatmanın tekrarı: run, current ve görevler zaten yazılmış. Tekrar hata değil ConditionFailed
        // ve gerçek current döner; hiçbir şey değişmez (adapter yazıları denetimlerle aynı gidiş-dönüşte gönderse bile).
        var task = new QueuedTask(CellQueueKind.Dispatch, new QueueKey(0, 4_000), B(1));
        var first = Snapshot("create-again", tasks: [task]);
        Assert.Equal(FlowWriteOutcome.Committed, (await Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.BrandNew, first), Ct)).Outcome);
        var again = await Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.BrandNew, first), Ct);
        Assert.Equal(FlowWriteOutcome.ConditionFailed, again.Outcome);
        Assert.Equal(first.Flow.RunId, again.Existing!.RunId);

        // Kapanmış run'ın yerine geçme de: ikinci deneme current'ı çalışan yeni run'da bulur.
        await Stores.Flows.UpdateAsync(new(Cell, Epoch, FlowUpdateMode.UpdateCurrent, Mutation(first.Flow, 1, status: FlowRunStatus.Closed)), Ct);
        var second = Snapshot("create-again", tasks: [task with { Key = new QueueKey(0, 4_001) }]);
        var replace = new CreateFlowRequest(Cell, Epoch, FlowCreateMode.ReplaceClosed, second, first.Flow.RunId);
        Assert.Equal(FlowWriteOutcome.Committed, (await Stores.Flows.CreateAsync(replace, Ct)).Outcome);
        var replayed = await Stores.Flows.CreateAsync(replace, Ct);
        Assert.Equal(FlowWriteOutcome.ConditionFailed, replayed.Outcome);
        Assert.Equal(second.Flow.RunId, replayed.Existing!.RunId);
        Assert.Equal(2, (await ReadQueue(CellQueueKind.Dispatch)).Tasks.Count);

        // Eski epoch'la tekrar: yazılar da hata verirdi, ama sonuç LeaseLost'tur.
        await Stores.Leases.UpdateAsync(Cell, Epoch, Epoch.Next(), Guid.NewGuid(), B(), Ct);
        Assert.Equal(FlowWriteOutcome.LeaseLost, (await Stores.Flows.CreateAsync(replace, Ct)).Outcome);
        Assert.Equal(second.Flow.RunId, (await Stores.Flows.GetCurrentAsync(Cell, Realm, "create-again", Ct))!.RunId);
    }

    [Fact]
    public async Task Replace_requires_the_previous_run_to_be_closed()
    {
        var first = Snapshot("reuse");
        await Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.BrandNew, first), Ct);

        var whileRunning = await Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.ReplaceClosed, Snapshot("reuse"), first.Flow.RunId), Ct);
        Assert.Equal(FlowWriteOutcome.ConditionFailed, whileRunning.Outcome);

        await Stores.Flows.UpdateAsync(new(Cell, Epoch, FlowUpdateMode.UpdateCurrent, Mutation(first.Flow, 1, status: FlowRunStatus.Closed)), Ct);
        var wrongPrevious = await Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.ReplaceClosed, Snapshot("reuse"), Guid.NewGuid()), Ct);
        Assert.Equal(FlowWriteOutcome.ConditionFailed, wrongPrevious.Outcome);
        Assert.Equal(2, wrongPrevious.Existing!.ExecutionStatus);

        var second = Snapshot("reuse");
        var replaced = await Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.ReplaceClosed, second, first.Flow.RunId), Ct);
        Assert.Equal(FlowWriteOutcome.Committed, replaced.Outcome);
        Assert.Equal(second.Flow.RunId, (await Stores.Flows.GetCurrentAsync(Cell, Realm, "reuse", Ct))!.RunId);
    }

    [Fact]
    public async Task Stale_epoch_writes_nothing_not_even_tasks()
    {
        var snap = Snapshot("fenced");
        await Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.BrandNew, snap), Ct);
        await Stores.Leases.UpdateAsync(Cell, Epoch, Epoch.Next(), Guid.NewGuid(), B(), Ct); // başka düğüm devraldı

        var task = new QueuedTask(CellQueueKind.Dispatch, new QueueKey(0, 1_000), B(1));
        var outcome = await Stores.Flows.UpdateAsync(new(Cell, Epoch, FlowUpdateMode.UpdateCurrent,
            Mutation(snap.Flow, 1, upsertSteps: new() { [9] = B(9) }, tasks: [task])), Ct);

        Assert.Equal(FlowWriteOutcome.LeaseLost, outcome);
        var record = await Stores.Flows.GetAsync(Cell, snap.Flow, Ct);
        Assert.Equal(1, record!.Snapshot.StateVersion);
        Assert.False(record.Snapshot.Steps.ContainsKey(9));
        Assert.Empty((await ReadQueue(CellQueueKind.Dispatch)).Tasks);
    }

    [Fact]
    public async Task Wrong_version_writes_nothing()
    {
        var snap = Snapshot("versioned");
        await Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.BrandNew, snap), Ct);

        var outcome = await Stores.Flows.UpdateAsync(new(Cell, Epoch, FlowUpdateMode.UpdateCurrent,
            Mutation(snap.Flow, 7, upsertSteps: new() { [9] = B(9) })), Ct);

        Assert.Equal(FlowWriteOutcome.ConditionFailed, outcome);
        Assert.False((await Stores.Flows.GetAsync(Cell, snap.Flow, Ct))!.Snapshot.Steps.ContainsKey(9));
    }

    [Fact]
    public async Task Updating_a_run_that_does_not_exist_writes_nothing()
    {
        // Run silinmiş ya da hiç yazılmamış: sürüm koşullu güncelleme hiçbir satırı değiştirmez, ardından gelen yazılar
        // (parçalar, gelen kutusu) da geri alınır.
        var missing = Snapshot("missing");
        var outcome = await Stores.Flows.UpdateAsync(new(Cell, Epoch, FlowUpdateMode.BypassCurrent,
            Mutation(missing.Flow, 0, upsertSteps: new() { [9] = B(9) }, appendInbox: B(1))), Ct);

        Assert.Equal(FlowWriteOutcome.ConditionFailed, outcome);
        Assert.Null(await Stores.Flows.GetAsync(Cell, missing.Flow, Ct));
    }

    [Fact]
    public async Task Inbox_appends_never_replace()
    {
        // Mongo plugin dersi: iki ekleme iki kayıt bırakmalı, ikincisi birincinin yerine geçmemeli.
        var snap = Snapshot("inbox");
        await Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.BrandNew, snap), Ct);
        await Stores.Flows.UpdateAsync(new(Cell, Epoch, FlowUpdateMode.UpdateCurrent, Mutation(snap.Flow, 1, appendInbox: B(1))), Ct);
        await Stores.Flows.UpdateAsync(new(Cell, Epoch, FlowUpdateMode.UpdateCurrent, Mutation(snap.Flow, 2, appendInbox: B(2))), Ct);

        var inbox = (await Stores.Flows.GetAsync(Cell, snap.Flow, Ct))!.Inbox;
        Assert.Equal(new byte[][] { [1], [2] }, inbox.Select(b => b.Data.ToArray()));

        await Stores.Flows.UpdateAsync(new(Cell, Epoch, FlowUpdateMode.UpdateCurrent, Mutation(snap.Flow, 3, clearInbox: true, appendInbox: B(3))), Ct);
        inbox = (await Stores.Flows.GetAsync(Cell, snap.Flow, Ct))!.Inbox;
        Assert.Equal(new byte[][] { [3] }, inbox.Select(b => b.Data.ToArray()));
    }

    [Fact]
    public async Task Deleting_a_realms_runs_removes_state_current_and_journal_trees_in_batches_and_is_fenced()
    {
        var (treeA, treeB, other) = (Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid());
        var a = Snapshot("doomed-a", steps: new() { [1] = B(1) }) with { JournalTreeId = treeA };
        var b = Snapshot("doomed-b") with { JournalTreeId = treeB };
        var foreignRealm = new RealmId(Guid.Parse("99999999-2222-3333-4444-555555555555"));
        var keep = Snapshot("kept") with { Flow = new FlowRef(foreignRealm, "kept", Guid.NewGuid()), JournalTreeId = other };
        foreach (var run in new[] { a, b, keep })
        {
            await Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.BrandNew, run), Ct);
        }
        await Stores.Flows.UpdateAsync(new(Cell, Epoch, FlowUpdateMode.UpdateCurrent, Mutation(a.Flow, 1, appendInbox: B(1))), Ct);
        await Append(treeA, treeA, node: 1, txn: 10, prev: 0, b: 1);
        await Append(treeA, Guid.NewGuid(), node: 1, txn: 11, prev: 0, b: 2); // aynı ağacın başka dalı (reset çatalı)
        await Append(treeB, treeB, node: 1, txn: 12, prev: 0, b: 3);
        await Append(other, other, node: 1, txn: 13, prev: 0, b: 4);

        // Eski sahip silemez.
        Assert.Equal((FlowWriteOutcome.LeaseLost, 0),
            await Stores.Flows.DeleteRealmRunsAsync(new DeleteRealmRunsRequest(Cell, new Epoch(Epoch.Value - 1), Realm, 10, JournalNodeLimit: 1000), Ct));
        Assert.NotNull(await Stores.Flows.GetAsync(Cell, a.Flow, Ct));

        // Parça parça: bir çağrı en fazla bir journal düğümü siler; run satırı ağacı bitince silinir. 3 düğüm + 2 run.
        Assert.Equal((FlowWriteOutcome.Committed, 1),
            await Stores.Flows.DeleteRealmRunsAsync(new DeleteRealmRunsRequest(Cell, Epoch, Realm, 1, JournalNodeLimit: 1), Ct));
        Assert.Equal(2, (await Stores.Flows.ListRunsAsync(Cell, null, 10, Ct)).Count(r => r.Flow.Realm == Realm));
        int total = 1, calls = 1;
        while (true)
        {
            var (outcome, deleted) = await Stores.Flows.DeleteRealmRunsAsync(new DeleteRealmRunsRequest(Cell, Epoch, Realm, 10, JournalNodeLimit: 1), Ct);
            Assert.Equal(FlowWriteOutcome.Committed, outcome);
            if (deleted == 0)
            {
                break;
            }
            Assert.True(++calls < 10);
            total += deleted;
        }
        Assert.Equal(5, total);

        Assert.Null(await Stores.Flows.GetAsync(Cell, a.Flow, Ct));
        Assert.Null(await Stores.Flows.GetCurrentAsync(Cell, Realm, "doomed-a", Ct));
        Assert.Null(await Stores.Flows.GetCurrentAsync(Cell, Realm, "doomed-b", Ct));
        Assert.Empty((await Stores.Journal.ReadAsync(new JournalRead(Cell, treeA, treeA, 1, 100, PageSize: 10), Ct)).Nodes);
        Assert.Empty((await Stores.Journal.ReadAsync(new JournalRead(Cell, treeB, treeB, 1, 100, PageSize: 10), Ct)).Nodes);
        Assert.Single((await Stores.Journal.ReadAsync(new JournalRead(Cell, other, other, 1, 100, PageSize: 10), Ct)).Nodes);
        Assert.Equal([keep.Flow], (await Stores.Flows.ListRunsAsync(Cell, null, 10, Ct)).Select(r => r.Flow));
    }

    [Fact]
    public async Task Orphan_journal_tree_scan_returns_unused_trees_written_before_the_threshold()
    {
        var used = Guid.NewGuid();
        var oldOrphan = Guid.NewGuid();
        var freshOrphan = Guid.NewGuid();
        await Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.BrandNew, Snapshot("used") with { JournalTreeId = used }), Ct);
        await Append(used, used, node: 1, txn: 10, prev: 0, b: 1);
        await Append(oldOrphan, oldOrphan, node: 1, txn: 11, prev: 0, b: 2);
        await Append(oldOrphan, oldOrphan, node: 2, txn: 12, prev: 11, b: 3);
        await Append(freshOrphan, freshOrphan, node: 1, txn: 13, prev: 0, b: 4);
        await Append(freshOrphan, freshOrphan, node: 2, txn: 500, prev: 13, b: 5); // eşiğin üstünde: yazısı hâlâ commit edilebilir

        var all = new List<Guid>();
        Guid? after = null;
        int pages = 0;
        do
        {
            var scan = await Stores.Flows.ScanOrphanJournalTreesAsync(Cell, after, writtenBeforeTxn: 100, limit: 1, Ct);
            all.AddRange(scan.Orphans);
            after = scan.Next;
            pages++;
        }
        while (after is not null && pages < 10);
        Assert.Equal([oldOrphan], all);
        Assert.InRange(pages, 3, 4); // bir ağaç bir sayfa; son sayfa boş olabilir
        Assert.Empty((await Stores.Flows.ScanOrphanJournalTreesAsync(Cell, null, writtenBeforeTxn: 100, limit: 10, Ct)).Orphans.Except([oldOrphan]));
    }

    [Fact]
    public async Task Stored_runs_are_found_by_their_full_key()
    {
        var first = Snapshot("find-1");
        var second = Snapshot("find-2");
        foreach (var run in new[] { first, second })
        {
            await Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.BrandNew, run), Ct);
        }
        FlowRef[] ask = [first.Flow, second.Flow, first.Flow with { RunId = Guid.NewGuid() }, first.Flow with { FlowId = "find-2" },
            first.Flow with { Realm = new RealmId(Guid.NewGuid()) }];

        Assert.Equal(new HashSet<FlowRef> { first.Flow, second.Flow }, (await Stores.Flows.FindStoredAsync(Cell, ask, Ct)).ToHashSet());
        Assert.Empty(await Stores.Flows.FindStoredAsync(new CellId(Cell.Value + 1), ask, Ct));
        Assert.Empty(await Stores.Flows.FindStoredAsync(Cell, [], Ct));

        Assert.Equal(FlowWriteOutcome.Committed, await Stores.Flows.DeleteRunAsync(new DeleteRunRequest(Cell, Epoch, first.Flow, 1, []), Ct));
        Assert.Equal([second.Flow], await Stores.Flows.FindStoredAsync(Cell, ask, Ct));
    }

    [Fact]
    public async Task A_deleted_run_leaves_its_journal_tree_until_no_run_uses_it()
    {
        var tree = Guid.NewGuid();
        var based = Snapshot("based", steps: new() { [1] = B(1) }) with { JournalTreeId = tree };
        var reset = Snapshot("reset") with { JournalTreeId = tree }; // reset run'ı tabanın ağacını paylaşır
        foreach (var run in new[] { based, reset })
        {
            await Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.BrandNew, run), Ct);
        }
        await Append(tree, tree, node: 1, txn: 10, prev: 0, b: 1);
        await Append(tree, Guid.NewGuid(), node: 1, txn: 11, prev: 0, b: 2);
        var task = new QueuedTask(CellQueueKind.Catalog, new QueueKey(0, 500), B(9));

        Assert.Equal(FlowWriteOutcome.LeaseLost,
            await Stores.Flows.DeleteRunAsync(new DeleteRunRequest(Cell, new Epoch(Epoch.Value - 1), based.Flow, 1, [task]), Ct));
        Assert.Equal(FlowWriteOutcome.ConditionFailed, await Stores.Flows.DeleteRunAsync(new DeleteRunRequest(Cell, Epoch, based.Flow, 2, [task]), Ct));
        Assert.Equal(FlowWriteOutcome.Committed, await Stores.Flows.DeleteRunAsync(new DeleteRunRequest(Cell, Epoch, based.Flow, 1, [task]), Ct));
        Assert.Null(await Stores.Flows.GetAsync(Cell, based.Flow, Ct));
        Assert.Null(await Stores.Flows.GetCurrentAsync(Cell, Realm, "based", Ct));
        Assert.Equal([task.Key], (await Stores.Queue.ReadAsync(Cell, CellQueueKind.Catalog, QueueKey.Min, QueueKey.Max, 10, Ct)).Tasks.Select(t => t.Key));
        Assert.Equal(FlowWriteOutcome.ConditionFailed, await Stores.Flows.DeleteRunAsync(new DeleteRunRequest(Cell, Epoch, based.Flow, 1, []), Ct));

        // Ağacı reset run'ı kullanıyor: silinmez. O da silinince parça parça silinir.
        Assert.Equal(0, await Stores.Flows.DeleteJournalTreeAsync(Cell, tree, 10, Ct));
        Assert.Single((await Stores.Journal.ReadAsync(new JournalRead(Cell, tree, tree, 1, 100, PageSize: 10), Ct)).Nodes);
        Assert.Equal(FlowWriteOutcome.Committed, await Stores.Flows.DeleteRunAsync(new DeleteRunRequest(Cell, Epoch, reset.Flow, 1, []), Ct));
        Assert.Equal(1, await Stores.Flows.DeleteJournalTreeAsync(Cell, tree, 1, Ct));
        Assert.Equal(1, await Stores.Flows.DeleteJournalTreeAsync(Cell, tree, 1, Ct));
        Assert.Equal(0, await Stores.Flows.DeleteJournalTreeAsync(Cell, tree, 1, Ct));
        Assert.Empty((await Stores.Journal.ReadAsync(new JournalRead(Cell, tree, tree, 1, 100, PageSize: 10), Ct)).Nodes);
    }

    [Fact]
    public async Task A_reset_run_is_written_only_while_its_base_run_exists()
    {
        var tree = Guid.NewGuid();
        var baseRun = Snapshot("reset-base") with { JournalTreeId = tree };
        var current = Snapshot("reset");
        await Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.BrandNew, current), Ct);
        UpdateFlowRequest Reset() => new(Cell, Epoch, FlowUpdateMode.UpdateCurrent, Mutation(current.Flow, 1, FlowRunStatus.Closed),
            Snapshot("reset") with { JournalTreeId = tree }) { NewRunBase = baseRun.Flow };

        // Taban silinmişse (ağacı temizlenmiş olabilir) yeni run yazılmaz.
        Assert.Equal(FlowWriteOutcome.ConditionFailed, await Stores.Flows.UpdateAsync(Reset(), Ct));
        Assert.Equal(current.Flow.RunId, (await Stores.Flows.GetCurrentAsync(Cell, Realm, "reset", Ct))!.RunId);

        await Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.BrandNew, baseRun), Ct);
        Assert.Equal(FlowWriteOutcome.Committed, await Stores.Flows.UpdateAsync(Reset(), Ct));
        Assert.NotEqual(current.Flow.RunId, (await Stores.Flows.GetCurrentAsync(Cell, Realm, "reset", Ct))!.RunId);
    }

    [Fact]
    public async Task Run_listing_pages_in_key_order_and_can_start_at_a_realm()
    {
        var other = new RealmId(Guid.Parse("99999999-2222-3333-4444-555555555555"));
        var runs = new[] { Snapshot("a"), Snapshot("b"), Snapshot("c") };
        foreach (var run in runs)
        {
            await Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.BrandNew, run), Ct);
        }
        var foreign = Snapshot("z") with { Flow = new FlowRef(other, "z", Guid.NewGuid()) };
        await Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.BrandNew, foreign), Ct);

        var first = await Stores.Flows.ListRunsAsync(Cell, new FlowRef(Realm, "", Guid.Empty), 2, Ct);
        Assert.Equal(["a", "b"], first.Select(r => r.Flow.FlowId));
        var rest = await Stores.Flows.ListRunsAsync(Cell, first[^1].Flow, 10, Ct);
        Assert.Contains(rest, r => r.Flow.FlowId == "c" && r.Flow.Realm == Realm);
        Assert.DoesNotContain(rest, r => r.Flow.Realm == Realm && r.Flow.FlowId is "a" or "b");
    }

    [Fact]
    public async Task Parts_are_written_as_deltas()
    {
        var snap = Snapshot("parts", steps: new() { [1] = B(1), [2] = B(2) });
        await Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.BrandNew, snap), Ct);
        await Stores.Flows.UpdateAsync(new(Cell, Epoch, FlowUpdateMode.UpdateCurrent,
            Mutation(snap.Flow, 1, upsertSteps: new() { [2] = B(22), [3] = B(3) }, deleteSteps: [1])), Ct);

        var steps = (await Stores.Flows.GetAsync(Cell, snap.Flow, Ct))!.Snapshot.Steps;
        Assert.Equal(new long[] { 2, 3 }, steps.Keys.Order());
        Assert.Equal(new byte[] { 22 }, steps[2].Data.ToArray());
    }

    [Fact]
    public async Task One_write_stores_many_parts_and_tasks_together()
    {
        // Bir yazının çok parçası ve görevi birlikte: içerikler karışmamalı, boş ve büyük içerik korunmalı.
        var big = new Blob(Enumerable.Range(0, 70_000).Select(i => (byte)i).ToArray(), new BlobFormat(BlobFormat.Protobuf, 1));
        var empty = new Blob(ReadOnlyMemory<byte>.Empty, new BlobFormat(BlobFormat.Protobuf, 2));
        var snap = Snapshot("many", steps: new() { [1] = B(1), [2] = big, [3] = empty })
            with { StepInputs = new Dictionary<long, Blob> { [1] = B(101), [2] = B(102) } };
        await Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.BrandNew, snap), Ct);
        var created = (await Stores.Flows.GetAsync(Cell, snap.Flow, Ct))!.Snapshot;
        Assert.Equal(big.Data.ToArray(), created.Steps[2].Data.ToArray());
        Assert.Equal((0, 2), (created.Steps[3].Data.Length, created.Steps[3].Format.Version));

        QueuedTask[] tasks = [.. Enumerable.Range(1, 5).Select(i => new QueuedTask(CellQueueKind.Dispatch, new QueueKey(0, 900 + i), B((byte)i))),
            new(CellQueueKind.Alarm, new QueueKey(5_000, 906), big)];
        Assert.Equal(FlowWriteOutcome.Committed, await Stores.Flows.UpdateAsync(new(Cell, Epoch, FlowUpdateMode.UpdateCurrent,
            Mutation(snap.Flow, 1, upsertSteps: new() { [3] = B(33), [4] = B(4) }, deleteSteps: [1, 2], tasks: tasks)
                with { UpsertAlarms = new Dictionary<string, Blob> { ["t'1"] = B(9), ["ç,{}"] = empty } }), Ct));
        var updated = (await Stores.Flows.GetAsync(Cell, snap.Flow, Ct))!.Snapshot;
        Assert.Equal(new long[] { 3, 4 }, updated.Steps.Keys.Order());
        Assert.Equal(new byte[] { 33 }, updated.Steps[3].Data.ToArray());
        Assert.Empty(updated.StepInputs);
        Assert.Equal(new byte[] { 9 }, updated.Alarms["t'1"].Data.ToArray());
        Assert.Equal(0, updated.Alarms["ç,{}"].Data.Length);

        var dispatch = await Stores.Queue.ReadAsync(Cell, CellQueueKind.Dispatch, new QueueKey(0, 901), new QueueKey(0, 906), 10, Ct);
        Assert.Equal(new byte[] { 1, 2, 3, 4, 5 }, dispatch.Tasks.Select(t => t.Payload.Data.Span[0]));
        var alarm = Assert.Single((await Stores.Queue.ReadAsync(Cell, CellQueueKind.Alarm, new QueueKey(5_000, 0), new QueueKey(5_001, 0), 10, Ct)).Tasks);
        Assert.Equal(big.Data.ToArray(), alarm.Payload.Data.ToArray());
    }

    [Fact]
    public async Task Step_inputs_are_a_separate_part_written_once_and_deleted_with_the_step()
    {
        var snap = Snapshot("inputs", steps: new() { [1] = B(1), [2] = B(2) }) with { StepInputs = new Dictionary<long, Blob> { [1] = B(101) } };
        await Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.BrandNew, snap), Ct);
        var created = (await Stores.Flows.GetAsync(Cell, snap.Flow, Ct))!.Snapshot;
        Assert.Equal(new byte[] { 101 }, created.StepInputs[1].Data.ToArray());
        Assert.Equal(new long[] { 1, 2 }, created.Steps.Keys.Order());

        // Step kaydının yeniden yazılması input'a dokunmaz; yeni input ayrı yazılır; silinen step input'uyla gider.
        await Stores.Flows.UpdateAsync(new(Cell, Epoch, FlowUpdateMode.UpdateCurrent,
            Mutation(snap.Flow, 1, upsertSteps: new() { [1] = B(11), [3] = B(3) }, deleteSteps: [2])
                with { UpsertStepInputs = new Dictionary<long, Blob> { [3] = B(103) } }), Ct);
        var updated = (await Stores.Flows.GetAsync(Cell, snap.Flow, Ct))!.Snapshot;
        Assert.Equal(new byte[] { 11 }, updated.Steps[1].Data.ToArray());
        Assert.Equal(new long[] { 1, 3 }, updated.StepInputs.Keys.Order());
        Assert.Equal(new byte[] { 101 }, updated.StepInputs[1].Data.ToArray());

        await Stores.Flows.UpdateAsync(new(Cell, Epoch, FlowUpdateMode.UpdateCurrent, Mutation(snap.Flow, 2, deleteSteps: [1])), Ct);
        Assert.Equal(new long[] { 3 }, (await Stores.Flows.GetAsync(Cell, snap.Flow, Ct))!.Snapshot.StepInputs.Keys);
    }

    [Fact]
    public async Task Nexus_operations_are_stored_with_the_run_updated_and_deleted()
    {
        var snap = Snapshot("nexus") with { NexusOperations = new Dictionary<long, Blob> { [5] = B(5), [6] = B(6) } };
        await Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.BrandNew, snap), Ct);
        Assert.Equal(new long[] { 5, 6 }, (await Stores.Flows.GetAsync(Cell, snap.Flow, Ct))!.Snapshot.NexusOperations.Keys.Order());

        await Stores.Flows.UpdateAsync(new(Cell, Epoch, FlowUpdateMode.UpdateCurrent, Mutation(snap.Flow, 1)
            with { UpsertNexusOperations = new Dictionary<long, Blob> { [5] = B(55), [7] = B(7) }, DeleteNexusOperations = [6] }), Ct);
        var updated = (await Stores.Flows.GetAsync(Cell, snap.Flow, Ct))!.Snapshot;
        Assert.Equal(new long[] { 5, 7 }, updated.NexusOperations.Keys.Order());
        Assert.Equal(new byte[] { 55 }, updated.NexusOperations[5].Data.ToArray());

        // İşlemsiz başlayan run'a sonradan eklenir.
        var plain = Snapshot("nexus-later");
        await Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.BrandNew, plain), Ct);
        Assert.Empty((await Stores.Flows.GetAsync(Cell, plain.Flow, Ct))!.Snapshot.NexusOperations);
        await Stores.Flows.UpdateAsync(new(Cell, Epoch, FlowUpdateMode.UpdateCurrent, Mutation(plain.Flow, 1)
            with { UpsertNexusOperations = new Dictionary<long, Blob> { [5] = B(5) } }), Ct);
        await Stores.Flows.UpdateAsync(new(Cell, Epoch, FlowUpdateMode.UpdateCurrent, Mutation(plain.Flow, 2) with { DeleteNexusOperations = [5] }), Ct);
        Assert.Empty((await Stores.Flows.GetAsync(Cell, plain.Flow, Ct))!.Snapshot.NexusOperations);
    }

    [Fact]
    public async Task Completion_callbacks_are_stored_with_the_run_and_updated()
    {
        var snap = Snapshot("callbacks") with { Callbacks = new Dictionary<long, Blob> { [1] = B(1), [2] = B(2) } };
        await Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.BrandNew, snap), Ct);
        Assert.Equal(new long[] { 1, 2 }, (await Stores.Flows.GetAsync(Cell, snap.Flow, Ct))!.Snapshot.Callbacks.Keys.Order());
        await Stores.Flows.UpdateAsync(new(Cell, Epoch, FlowUpdateMode.UpdateCurrent, Mutation(snap.Flow, 1)
            with { UpsertCallbacks = new Dictionary<long, Blob> { [2] = B(22) } }), Ct);
        var updated = (await Stores.Flows.GetAsync(Cell, snap.Flow, Ct))!.Snapshot;
        Assert.Equal(new long[] { 1, 2 }, updated.Callbacks.Keys.Order());
        Assert.Equal(new byte[] { 22 }, updated.Callbacks[2].Data.ToArray());

        // Geri çağrısız başlayan run'a sonradan eklenir.
        var plain = Snapshot("callbacks-later");
        await Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.BrandNew, plain), Ct);
        Assert.Empty((await Stores.Flows.GetAsync(Cell, plain.Flow, Ct))!.Snapshot.Callbacks);
        await Stores.Flows.UpdateAsync(new(Cell, Epoch, FlowUpdateMode.UpdateCurrent, Mutation(plain.Flow, 1)
            with { UpsertCallbacks = new Dictionary<long, Blob> { [1] = B(1) } }), Ct);
        Assert.Equal(new byte[] { 1 }, (await Stores.Flows.GetAsync(Cell, plain.Flow, Ct))!.Snapshot.Callbacks[1].Data.ToArray());
    }

    [Fact]
    public async Task Update_mode_must_match_whether_the_run_is_current()
    {
        var snap = Snapshot("mode");
        await Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.BrandNew, snap), Ct);

        var bypass = await Stores.Flows.UpdateAsync(new(Cell, Epoch, FlowUpdateMode.BypassCurrent, Mutation(snap.Flow, 1)), Ct);
        Assert.Equal(FlowWriteOutcome.ConditionFailed, bypass);
    }

    [Fact]
    public async Task Invalid_new_run_is_rejected_before_writing()
    {
        var first = Snapshot("bad-can");
        await Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.BrandNew, first), Ct);

        // Eski run kapanmamış, ya da yeni run başka bir flow ID taşıyor: argüman hatası, hiçbir şey yazılmaz.
        await Assert.ThrowsAsync<ArgumentException>(() => Stores.Flows.UpdateAsync(
            new(Cell, Epoch, FlowUpdateMode.UpdateCurrent, Mutation(first.Flow, 1), Snapshot("bad-can")), Ct).AsTask());
        await Assert.ThrowsAsync<ArgumentException>(() => Stores.Flows.UpdateAsync(
            new(Cell, Epoch, FlowUpdateMode.UpdateCurrent, Mutation(first.Flow, 1, status: FlowRunStatus.Closed), Snapshot("other-flow")), Ct).AsTask());
        Assert.Equal(first.Flow.RunId, (await Stores.Flows.GetCurrentAsync(Cell, Realm, "bad-can", Ct))!.RunId);
    }

    [Fact]
    public async Task Failed_continue_as_new_writes_neither_run()
    {
        var first = Snapshot("can-fail");
        await Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.BrandNew, first), Ct);
        var next = Snapshot("can-fail");

        var outcome = await Stores.Flows.UpdateAsync(new(Cell, Epoch, FlowUpdateMode.UpdateCurrent,
            Mutation(first.Flow, 99, status: FlowRunStatus.Closed), next), Ct);

        Assert.Equal(FlowWriteOutcome.ConditionFailed, outcome);
        Assert.Null(await Stores.Flows.GetAsync(Cell, next.Flow, Ct));
        Assert.Equal(first.Flow.RunId, (await Stores.Flows.GetCurrentAsync(Cell, Realm, "can-fail", Ct))!.RunId);
    }

    [Fact]
    public async Task Continue_as_new_moves_current_in_the_same_transaction()
    {
        var first = Snapshot("can");
        await Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.BrandNew, first), Ct);
        var next = Snapshot("can");

        var outcome = await Stores.Flows.UpdateAsync(new(Cell, Epoch, FlowUpdateMode.UpdateCurrent,
            Mutation(first.Flow, 1, status: FlowRunStatus.Closed), next), Ct);

        Assert.Equal(FlowWriteOutcome.Committed, outcome);
        Assert.Equal(next.Flow.RunId, (await Stores.Flows.GetCurrentAsync(Cell, Realm, "can", Ct))!.RunId);
        Assert.NotNull(await Stores.Flows.GetAsync(Cell, next.Flow, Ct));
        // Eski run artık current değil: UpdateCurrent reddedilir, geç bir yazı yalnızca BypassCurrent ile yapılabilir.
        Assert.Equal(FlowWriteOutcome.ConditionFailed,
            await Stores.Flows.UpdateAsync(new(Cell, Epoch, FlowUpdateMode.UpdateCurrent, Mutation(first.Flow, 2, status: FlowRunStatus.Closed)), Ct));
        Assert.Equal(FlowWriteOutcome.Committed,
            await Stores.Flows.UpdateAsync(new(Cell, Epoch, FlowUpdateMode.BypassCurrent, Mutation(first.Flow, 2, status: FlowRunStatus.Closed)), Ct));
    }

    [Fact]
    public async Task Repeating_a_committed_continue_as_new_fails_its_condition_without_an_error()
    {
        // Sonucu belirsiz commit'in tekrarı: ardıl run ve görevleri zaten yazılmış. Tekrar hata değil ConditionFailed
        // döner ve hiçbir şeyi değiştirmez (adapter yazıları denetimlerle aynı gidiş-dönüşte gönderse bile).
        var first = Snapshot("can-again");
        await Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.BrandNew, first), Ct);
        var next = Snapshot("can-again");
        var task = new QueuedTask(CellQueueKind.Dispatch, new QueueKey(0, 2_000), B(1));
        UpdateFlowRequest Write() => new(Cell, Epoch, FlowUpdateMode.UpdateCurrent,
            Mutation(first.Flow, 1, status: FlowRunStatus.Closed, tasks: [task]), next);

        Assert.Equal(FlowWriteOutcome.Committed, await Stores.Flows.UpdateAsync(Write(), Ct));
        Assert.Equal(FlowWriteOutcome.ConditionFailed, await Stores.Flows.UpdateAsync(Write(), Ct));
        Assert.Equal(next.Flow.RunId, (await Stores.Flows.GetCurrentAsync(Cell, Realm, "can-again", Ct))!.RunId);
        Assert.Single((await ReadQueue(CellQueueKind.Dispatch)).Tasks);
    }

    [Fact]
    public async Task A_stale_epoch_write_whose_writes_would_also_fail_reports_lease_lost()
    {
        // Eski sahip, aynı görev anahtarıyla zaten commit edilmiş bir yazıyı tekrarlar: yazı da hata verirdi, ama sonuç
        // denetime göre LeaseLost'tur (istisna değil) ve hiçbir şey değişmez.
        var snap = Snapshot("stale-dup");
        await Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.BrandNew, snap), Ct);
        var task = new QueuedTask(CellQueueKind.Dispatch, new QueueKey(0, 3_000), B(1));
        Assert.Equal(FlowWriteOutcome.Committed, await Stores.Flows.UpdateAsync(new(Cell, Epoch, FlowUpdateMode.UpdateCurrent,
            Mutation(snap.Flow, 1, tasks: [task])), Ct));
        await Stores.Leases.UpdateAsync(Cell, Epoch, Epoch.Next(), Guid.NewGuid(), B(), Ct);

        Assert.Equal(FlowWriteOutcome.LeaseLost, await Stores.Flows.UpdateAsync(new(Cell, Epoch, FlowUpdateMode.UpdateCurrent,
            Mutation(snap.Flow, 2, appendInbox: B(7), tasks: [task])), Ct));
        var record = await Stores.Flows.GetAsync(Cell, snap.Flow, Ct);
        Assert.Equal(2, record!.Snapshot.StateVersion);
        Assert.Empty(record.Inbox);
        Assert.Single((await ReadQueue(CellQueueKind.Dispatch)).Tasks);
    }

    [Fact]
    public async Task An_unchanged_current_status_is_still_readable_after_many_writes()
    {
        var snap = Snapshot("same-status");
        await Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.BrandNew, snap), Ct);
        for (long v = 1; v <= 3; v++)
        {
            Assert.Equal(FlowWriteOutcome.Committed, await Stores.Flows.UpdateAsync(new(Cell, Epoch, FlowUpdateMode.UpdateCurrent,
                Mutation(snap.Flow, v, upsertSteps: new() { [v] = B((byte)v) })), Ct));
        }
        var current = await Stores.Flows.GetCurrentAsync(Cell, Realm, "same-status", Ct);
        Assert.Equal((snap.Flow.RunId, FlowRunStatus.Running), (current!.RunId, current.Status));
        Assert.Equal(FlowWriteOutcome.Committed, await Stores.Flows.UpdateAsync(new(Cell, Epoch, FlowUpdateMode.UpdateCurrent,
            Mutation(snap.Flow, 4, status: FlowRunStatus.Closed)), Ct));
        Assert.Equal(FlowRunStatus.Closed, (await Stores.Flows.GetCurrentAsync(Cell, Realm, "same-status", Ct))!.Status);
    }

    [Fact]
    public async Task Tasks_are_written_with_the_flow_and_visible_in_the_queue()
    {
        var dispatch = new QueuedTask(CellQueueKind.Dispatch, new QueueKey(0, 10), B(1));
        var alarm = new QueuedTask(CellQueueKind.Alarm, new QueueKey(500, 11), B(2));
        var outbound = new QueuedTask(CellQueueKind.Outbound, new QueueKey(0, 12), B(3));
        var snap = Snapshot("tasks", tasks: [dispatch, alarm, outbound]);
        await Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.BrandNew, snap), Ct);

        Assert.Equal(new[] { dispatch.Key }, (await ReadQueue(CellQueueKind.Dispatch)).Tasks.Select(t => t.Key));
        Assert.Equal(new[] { alarm.Key }, (await ReadQueue(CellQueueKind.Alarm)).Tasks.Select(t => t.Key));
        Assert.Equal(new[] { outbound.Key }, (await ReadQueue(CellQueueKind.Outbound)).Tasks.Select(t => t.Key));
    }

    [Fact]
    public async Task Tasks_without_a_run_are_written_and_fenced_by_the_epoch()
    {
        var alarm = new QueuedTask(CellQueueKind.Alarm, new QueueKey(700, 20), B(3));
        Assert.Equal(FlowWriteOutcome.Committed, await Stores.Flows.EnqueueAsync(Cell, Epoch, [alarm], Ct));
        Assert.Equal(new[] { alarm.Key }, (await ReadQueue(CellQueueKind.Alarm)).Tasks.Select(t => t.Key));

        await Stores.Leases.UpdateAsync(Cell, Epoch, Epoch.Next(), Guid.NewGuid(), B(), Ct); // başka düğüm devraldı
        var stale = new QueuedTask(CellQueueKind.Alarm, new QueueKey(800, 21), B(4));
        Assert.Equal(FlowWriteOutcome.LeaseLost, await Stores.Flows.EnqueueAsync(Cell, Epoch, [stale], Ct));
        Assert.Equal(new[] { alarm.Key }, (await ReadQueue(CellQueueKind.Alarm)).Tasks.Select(t => t.Key));
    }

    // ---------- Kuyruk ----------

    [Fact]
    public async Task Parking_moves_a_task_out_of_its_queue_without_losing_it()
    {
        var keep = new QueuedTask(CellQueueKind.Alarm, new QueueKey(500, 11), B(1));
        var poison = new QueuedTask(CellQueueKind.Alarm, new QueueKey(400, 12), B(7));
        await Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.BrandNew, Snapshot("park", tasks: [keep, poison])), Ct);

        Assert.True(await Stores.Queue.ParkAsync(Cell, Epoch, CellQueueKind.Alarm, poison.Key, Ct));
        Assert.True(await Stores.Queue.ParkAsync(Cell, Epoch, CellQueueKind.Alarm, poison.Key, Ct)); // tekrarı zararsız

        Assert.Equal(new[] { keep.Key }, (await ReadQueue(CellQueueKind.Alarm)).Tasks.Select(t => t.Key));
        var parked = (await ReadQueue(ParkedQueueKind.Of(CellQueueKind.Alarm))).Tasks.Single();
        Assert.Equal(poison.Key, parked.Key);
        Assert.Equal(new byte[] { 7 }, parked.Payload.Data.ToArray());
    }

    [Fact]
    public async Task Queue_reads_in_key_order_with_paging()
    {
        var tasks = new[] { 30L, 10L, 20L, 40L }.Select(id => new QueuedTask(CellQueueKind.Dispatch, new QueueKey(0, id), B((byte)id))).ToArray();
        await Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.BrandNew, Snapshot("q", tasks: tasks)), Ct);

        var page1 = await Stores.Queue.ReadAsync(Cell, CellQueueKind.Dispatch, QueueKey.Min, new QueueKey(0, 1_000), 2, Ct);
        Assert.Equal(new long[] { 10, 20 }, page1.Tasks.Select(t => t.Key.TaskId));
        Assert.Equal(new QueueKey(0, 30), page1.NextKey);

        var page2 = await Stores.Queue.ReadAsync(Cell, CellQueueKind.Dispatch, page1.NextKey!.Value, new QueueKey(0, 1_000), 2, Ct);
        Assert.Equal(new long[] { 30, 40 }, page2.Tasks.Select(t => t.Key.TaskId));
        Assert.Null(page2.NextKey);
    }

    [Fact]
    public async Task Alarm_queue_orders_by_fire_time_then_task_id()
    {
        var tasks = new[] { new QueueKey(200, 1), new QueueKey(100, 9), new QueueKey(100, 3) }
            .Select(k => new QueuedTask(CellQueueKind.Alarm, k, B(1))).ToArray();
        await Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.BrandNew, Snapshot("alarms", tasks: tasks)), Ct);

        var page = await Stores.Queue.ReadAsync(Cell, CellQueueKind.Alarm, QueueKey.Min, new QueueKey(150, 0), 10, Ct);
        Assert.Equal(new[] { new QueueKey(100, 3), new QueueKey(100, 9) }, page.Tasks.Select(t => t.Key));
    }

    [Fact]
    public async Task Range_complete_deletes_only_the_range_and_rejects_unbounded()
    {
        var tasks = new[] { 1L, 2L, 3L }.Select(id => new QueuedTask(CellQueueKind.Dispatch, new QueueKey(0, id), B(1))).ToArray();
        await Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.BrandNew, Snapshot("rc", tasks: tasks)), Ct);

        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(
            () => Stores.Queue.RangeCompleteAsync(Cell, Epoch, CellQueueKind.Dispatch, QueueKey.Min, default, Ct).AsTask());
        Assert.True(await Stores.Queue.RangeCompleteAsync(Cell, Epoch, CellQueueKind.Dispatch, QueueKey.Min, new QueueKey(0, 3), Ct));

        Assert.Equal(new long[] { 3 }, (await ReadQueue(CellQueueKind.Dispatch)).Tasks.Select(t => t.Key.TaskId));
    }

    [Fact]
    public async Task Queue_deletes_by_a_previous_owner_are_fenced()
    {
        // Fable Faz 2: cell'i kaybettiğini bilmeyen eski sahip, yeni sahibin alarmlarını silmemeli ya da park etmemeli.
        var alarm = new QueuedTask(CellQueueKind.Alarm, new QueueKey(100, 5), B(1));
        await Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.BrandNew, Snapshot("fenced-queue", tasks: [alarm])), Ct);
        await Stores.Leases.UpdateAsync(Cell, Epoch, Epoch.Next(), Guid.NewGuid(), B(), Ct); // başka bir düğüm devraldı

        Assert.False(await Stores.Queue.RangeCompleteAsync(Cell, Epoch, CellQueueKind.Alarm, QueueKey.Min, new QueueKey(1_000, 0), Ct));
        Assert.False(await Stores.Queue.ParkAsync(Cell, Epoch, CellQueueKind.Alarm, alarm.Key, Ct));
        Assert.Equal(new[] { alarm.Key }, (await ReadQueue(CellQueueKind.Alarm)).Tasks.Select(t => t.Key));
        Assert.Empty((await ReadQueue(ParkedQueueKind.Of(CellQueueKind.Alarm))).Tasks);

        Assert.True(await Stores.Queue.RangeCompleteAsync(Cell, Epoch.Next(), CellQueueKind.Alarm, QueueKey.Min, new QueueKey(1_000, 0), Ct));
        Assert.Empty((await ReadQueue(CellQueueKind.Alarm)).Tasks);
    }

    // ---------- Journal ----------

    [Fact]
    public async Task Journal_skips_orphan_writes_and_follows_the_valid_chain()
    {
        var (tree, branch) = (Guid.NewGuid(), Guid.NewGuid());
        await Append(tree, branch, node: 1, txn: 10, prev: 0, b: 1);
        await Append(tree, branch, node: 3, txn: 20, prev: 10, b: 2);   // başarısız bir flow yazısının sahipsiz düğümü
        await Append(tree, branch, node: 3, txn: 30, prev: 10, b: 3);   // yeniden deneme: geçerli olan
        await Append(tree, branch, node: 5, txn: 40, prev: 30, b: 4);
        await Append(tree, branch, node: 5, txn: 40, prev: 30, b: 4);   // idempotent tekrar

        var page = await Stores.Journal.ReadAsync(new JournalRead(Cell, tree, branch, 1, 100, PageSize: 10), Ct);
        Assert.Equal(new long[] { 10, 30, 40 }, page.Nodes.Select(n => n.TxnId));
        Assert.Equal(new byte[] { 4 }, page.Nodes[^1].Events.Data.ToArray());
    }

    [Fact]
    public async Task Branches_of_one_tree_are_isolated_even_with_the_same_node_ids()
    {
        // Reset çatalı: aynı ağaçta iki dal aynı düğüm numaralarını kullanır; okuma yalnızca istenen dalı görür.
        var (tree, baseRun, fork) = (Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid());
        await Append(tree, baseRun, node: 1, txn: 10, prev: 0, b: 1);
        await Append(tree, baseRun, node: 4, txn: 20, prev: 10, b: 2);
        await Append(tree, fork, node: 4, txn: 30, prev: 10, b: 3);

        var page = await Stores.Journal.ReadAsync(new JournalRead(Cell, tree, fork, 4, 100, PageSize: 10, AnchorTxnId: 10), Ct);
        Assert.Equal(new long[] { 30 }, page.Nodes.Select(n => n.TxnId));
        var baseTail = await Stores.Journal.ReadAsync(new JournalRead(Cell, tree, baseRun, 4, 100, PageSize: 10, AnchorTxnId: 10), Ct);
        Assert.Equal(new byte[] { 2 }, baseTail.Nodes.Single().Events.Data.ToArray());
    }

    [Fact]
    public async Task Orphan_nodes_of_a_failed_multi_node_write_are_skipped()
    {
        // Başarısız yazı 2 ve 4'e yazdı; yeniden deneme 2 ve 3'e (farklı sınırlarla). 4 sahipsiz kalır ve atlanır.
        var (tree, branch) = (Guid.NewGuid(), Guid.NewGuid());
        await Append(tree, branch, node: 1, txn: 10, prev: 0, b: 1);
        await Append(tree, branch, node: 2, txn: 20, prev: 10, b: 9);   // başarısız yazının 1. düğümü
        await Append(tree, branch, node: 4, txn: 21, prev: 20, b: 9);   // başarısız yazının 2. düğümü
        await Append(tree, branch, node: 2, txn: 30, prev: 10, b: 2);   // yeniden deneme
        await Append(tree, branch, node: 3, txn: 31, prev: 30, b: 3);
        await Append(tree, branch, node: 6, txn: 40, prev: 31, b: 4);   // sonraki yazı

        var page = await Stores.Journal.ReadAsync(new JournalRead(Cell, tree, branch, 1, 100, PageSize: 10), Ct);
        Assert.Equal(new long[] { 10, 30, 31, 40 }, page.Nodes.Select(n => n.TxnId));
        Assert.Equal(JournalPageStatus.Complete, page.Status);
        Assert.Null(page.Next);
    }

    [Fact]
    public async Task Many_orphans_on_one_node_do_not_end_the_history_early()
    {
        // Fable 1a Y2: geçerli satırın üstünde PageSize*4'ten fazla sahipsiz satır olsa da zincir sürmeli.
        var (tree, branch) = (Guid.NewGuid(), Guid.NewGuid());
        await Append(tree, branch, node: 1, txn: 1, prev: 0, b: 1);
        for (long orphan = 100; orphan < 120; orphan++)
        {
            await Append(tree, branch, node: 2, txn: orphan, prev: 999, b: 0); // zincire bağlanmayan yazılar
        }
        await Append(tree, branch, node: 2, txn: 5, prev: 1, b: 2);
        await Append(tree, branch, node: 3, txn: 6, prev: 5, b: 3);

        var all = await ReadAll(new JournalRead(Cell, tree, branch, 1, 100, PageSize: 2));
        Assert.Equal(new long[] { 1, 5, 6 }, all.Select(n => n.TxnId));
    }

    [Fact]
    public async Task Reading_from_the_middle_without_an_anchor_starts_at_the_highest_txn()
    {
        // Fable 1a Y3: önceki düğümün txn'ini bilmeyen okuyucu boş sonuç almamalı.
        var (tree, branch) = (Guid.NewGuid(), Guid.NewGuid());
        await Append(tree, branch, node: 1, txn: 10, prev: 0, b: 1);
        await Append(tree, branch, node: 4, txn: 20, prev: 10, b: 2);
        await Append(tree, branch, node: 6, txn: 30, prev: 20, b: 3);

        var page = await Stores.Journal.ReadAsync(new JournalRead(Cell, tree, branch, 4, 100, PageSize: 10), Ct);
        Assert.Equal(new long[] { 20, 30 }, page.Nodes.Select(n => n.TxnId));
        Assert.Equal(JournalPageStatus.Complete, page.Status);
    }

    [Fact]
    public async Task Conflicting_rewrite_of_a_journal_node_is_rejected()
    {
        var (tree, branch) = (Guid.NewGuid(), Guid.NewGuid());
        await Append(tree, branch, node: 1, txn: 10, prev: 0, b: 1);
        await Append(tree, branch, node: 1, txn: 10, prev: 0, b: 1); // aynı içerik: kabul
        await Assert.ThrowsAsync<JournalConflictException>(() => Append(tree, branch, node: 1, txn: 10, prev: 0, b: 2));
    }

    [Fact]
    public async Task Create_commits_its_journal_nodes_with_the_run()
    {
        var (snap, tree) = (Snapshot("journal-create"), Guid.NewGuid());
        var request = new CreateFlowRequest(Cell, Epoch, FlowCreateMode.BrandNew, snap) { Journal = [Node(tree, 1, 10, 0, 1), Node(tree, 3, 11, 10, 2)] };
        Assert.Equal(FlowWriteOutcome.Committed, (await Stores.Flows.CreateAsync(request, Ct)).Outcome);

        Assert.Equal(new long[] { 10, 11 }, (await ReadTree(tree)).Select(n => n.TxnId));
    }

    [Fact]
    public async Task Failed_create_leaves_no_journal_nodes()
    {
        // Koşul hatası (ID zaten var) ve eski epoch: run da journal düğümleri de yazılmaz (sahipsiz düğüm kalmaz).
        await Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.BrandNew, Snapshot("journal-dup")), Ct);
        var dupTree = Guid.NewGuid();
        var dup = new CreateFlowRequest(Cell, Epoch, FlowCreateMode.BrandNew, Snapshot("journal-dup")) { Journal = [Node(dupTree, 1, 20, 0, 1)] };
        Assert.Equal(FlowWriteOutcome.ConditionFailed, (await Stores.Flows.CreateAsync(dup, Ct)).Outcome);
        Assert.Empty(await ReadTree(dupTree));

        await Stores.Leases.UpdateAsync(Cell, Epoch, Epoch.Next(), Guid.NewGuid(), B(), Ct);
        var staleTree = Guid.NewGuid();
        var stale = new CreateFlowRequest(Cell, Epoch, FlowCreateMode.BrandNew, Snapshot("journal-stale")) { Journal = [Node(staleTree, 1, 21, 0, 1)] };
        Assert.Equal(FlowWriteOutcome.LeaseLost, (await Stores.Flows.CreateAsync(stale, Ct)).Outcome);
        Assert.Empty(await ReadTree(staleTree));
    }

    [Fact]
    public async Task Update_commits_its_journal_nodes_only_when_the_write_commits()
    {
        var (snap, tree) = (Snapshot("journal-update"), Guid.NewGuid());
        await Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.BrandNew, snap) { Journal = [Node(tree, 1, 10, 0, 1)] }, Ct);

        var wrongVersion = new UpdateFlowRequest(Cell, Epoch, FlowUpdateMode.UpdateCurrent, Mutation(snap.Flow, 7)) { Journal = [Node(tree, 3, 30, 10, 9)] };
        Assert.Equal(FlowWriteOutcome.ConditionFailed, await Stores.Flows.UpdateAsync(wrongVersion, Ct));
        var ok = new UpdateFlowRequest(Cell, Epoch, FlowUpdateMode.UpdateCurrent, Mutation(snap.Flow, 1)) { Journal = [Node(tree, 3, 40, 10, 3)] };
        Assert.Equal(FlowWriteOutcome.Committed, await Stores.Flows.UpdateAsync(ok, Ct));
        await Stores.Leases.UpdateAsync(Cell, Epoch, Epoch.Next(), Guid.NewGuid(), B(), Ct);
        var stale = new UpdateFlowRequest(Cell, Epoch, FlowUpdateMode.UpdateCurrent, Mutation(snap.Flow, 2)) { Journal = [Node(tree, 5, 50, 40, 5)] };
        Assert.Equal(FlowWriteOutcome.LeaseLost, await Stores.Flows.UpdateAsync(stale, Ct));

        var rows = await ReadTree(tree);
        Assert.Equal(new long[] { 10, 40 }, rows.Select(n => n.TxnId));
    }

    [Fact]
    public async Task Conflicting_journal_node_rolls_back_the_whole_flow_write()
    {
        var (snap, tree) = (Snapshot("journal-conflict"), Guid.NewGuid());
        await Stores.Flows.CreateAsync(new(Cell, Epoch, FlowCreateMode.BrandNew, snap) { Journal = [Node(tree, 1, 10, 0, 1)] }, Ct);

        // Aynı (düğüm, txn) aynı içerikle: tekrar sayılır, yazı commit edilir.
        var same = new UpdateFlowRequest(Cell, Epoch, FlowUpdateMode.UpdateCurrent, Mutation(snap.Flow, 1)) { Journal = [Node(tree, 1, 10, 0, 1)] };
        Assert.Equal(FlowWriteOutcome.Committed, await Stores.Flows.UpdateAsync(same, Ct));

        // Farklı içerik: hata, durum yazısı da geri alınır.
        var tasks = new[] { new QueuedTask(CellQueueKind.Dispatch, new QueueKey(0, 900), B(9)) };
        var different = new UpdateFlowRequest(Cell, Epoch, FlowUpdateMode.UpdateCurrent, Mutation(snap.Flow, 2, tasks: tasks))
        {
            Journal = [Node(tree, 3, 30, 10, 3), Node(tree, 1, 10, 0, 2)],
        };
        await Assert.ThrowsAsync<JournalConflictException>(() => Stores.Flows.UpdateAsync(different, Ct).AsTask());
        Assert.Equal(2, (await Stores.Flows.GetAsync(Cell, snap.Flow, Ct))!.Snapshot.StateVersion);
        Assert.Equal(new long[] { 10 }, (await ReadTree(tree)).Select(n => n.TxnId));
        Assert.Empty((await ReadQueue(CellQueueKind.Dispatch)).Tasks);

        var create = new CreateFlowRequest(Cell, Epoch, FlowCreateMode.BrandNew, Snapshot("journal-conflict-2")) { Journal = [Node(tree, 1, 10, 0, 7)] };
        await Assert.ThrowsAsync<JournalConflictException>(() => Stores.Flows.CreateAsync(create, Ct).AsTask());
        Assert.Null(await Stores.Flows.GetCurrentAsync(Cell, Realm, "journal-conflict-2", Ct));
    }

    [Fact]
    public void Journal_nodes_of_another_cell_are_rejected()
    {
        var other = new JournalAppend(new CellId(Cell.Value + 1), Guid.NewGuid(), Guid.NewGuid(), 1, 1, 0, 0, B(1));
        Assert.Throws<ArgumentException>(() => new CreateFlowRequest(Cell, Epoch, FlowCreateMode.BrandNew, Snapshot("x")) { Journal = [other] }.Validate());
    }

    [Fact]
    public async Task Journal_pages_continue_the_chain()
    {
        var (tree, branch) = (Guid.NewGuid(), Guid.NewGuid());
        long prev = 0;
        for (long node = 1; node <= 5; node++)
        {
            await Append(tree, branch, node, txn: node * 10, prev: prev, b: (byte)node);
            prev = node * 10;
        }

        var read = new JournalRead(Cell, tree, branch, 1, 100, PageSize: 2);
        var page1 = await Stores.Journal.ReadAsync(read, Ct);
        Assert.Equal(new long[] { 1, 2 }, page1.Nodes.Select(n => n.NodeId));
        Assert.Equal(JournalPageStatus.More, page1.Status);
        var page2 = await Stores.Journal.ReadAsync(JournalPaging.NextRead(read, page1.Next!.Value) with { PageSize = 10 }, Ct);
        Assert.Equal(new long[] { 3, 4, 5 }, page2.Nodes.Select(n => n.NodeId));
        Assert.Equal(JournalPageStatus.Complete, page2.Status);
    }

    // ---------- Yardımcılar ----------

    private async Task<List<JournalRow>> ReadAll(JournalRead read)
    {
        var all = new List<JournalRow>();
        while (true)
        {
            var page = await Stores.Journal.ReadAsync(read, Ct);
            all.AddRange(page.Nodes);
            if (page.Next is not { } next)
            {
                Assert.Equal(JournalPageStatus.Complete, page.Status);
                return all;
            }
            read = JournalPaging.NextRead(read, next);
        }
    }

    private async Task<IReadOnlyList<JournalRow>> ReadTree(Guid tree) =>
        (await Stores.Journal.ReadAsync(new JournalRead(Cell, tree, tree, 1, 100, PageSize: 100), Ct)).Nodes;

    private static JournalAppend Node(Guid tree, long node, long txn, long prev, byte b) => new(Cell, tree, tree, node, txn, prev, EventVersion: 0, B(b));

    private Task<QueuePage> ReadQueue(CellQueueKind kind) =>
        Stores.Queue.ReadAsync(Cell, kind, QueueKey.Min, new QueueKey(long.MaxValue - 1, 0), 100, Ct).AsTask();

    private Task Append(Guid tree, Guid branch, long node, long txn, long prev, byte b) =>
        Stores.Journal.AppendAsync(new JournalAppend(Cell, tree, branch, node, txn, prev, EventVersion: 0, B(b)), Ct).AsTask();

    protected static Blob B(params byte[] bytes) => new(bytes, Pb);

    private static readonly DateTimeOffset StartedAt = new(2026, 11, 28, 1, 2, 3, TimeSpan.Zero);

    private static FlowSnapshot Snapshot(string flowId,
        Dictionary<long, Blob>? steps = null, Dictionary<string, Blob>? alarms = null, IReadOnlyList<QueuedTask>? tasks = null) =>
        new(new FlowRef(Realm, flowId, Guid.NewGuid()), $"req-{flowId}", FlowRunStatus.Running, ExecutionStatus: 1, StartedAt,
            StateVersion: 1, NextEntryId: 3, LastWriteVersion: 0, Info: B(42),
            steps ?? new Dictionary<long, Blob>(), alarms ?? new Dictionary<string, Blob>(), new Dictionary<long, Blob>(), tasks ?? []);

    private static FlowMutation Mutation(FlowRef flow, long expectedVersion,
        FlowRunStatus status = FlowRunStatus.Running,
        Dictionary<long, Blob>? upsertSteps = null, long[]? deleteSteps = null,
        Blob? appendInbox = null, bool clearInbox = false, IReadOnlyList<QueuedTask>? tasks = null) =>
        new(flow, expectedVersion, status, ExecutionStatus: status == FlowRunStatus.Closed ? 2 : 1, NextEntryId: 10, LastWriteVersion: 0, Info: B(43),
            upsertSteps ?? new Dictionary<long, Blob>(), deleteSteps ?? [], new Dictionary<string, Blob>(), [],
            new Dictionary<long, Blob>(), [], appendInbox, clearInbox, tasks ?? []);
}
