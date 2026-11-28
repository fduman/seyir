using Seyir.Core.Flows;
using Seyir.Core.Ports;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.History.V1;

namespace Seyir.Core.Tests;

/// <summary>Atalı daldan okuma (reset çatalı): ortak kısım atadan, kalan dalın kendisinden; zincir çapası sınırda taşınır.</summary>
public sealed class JournalReaderTests
{
    private static readonly CellId Cell = new(1);
    private static readonly Guid Tree = Guid.NewGuid();
    private static readonly Guid Base = Guid.NewGuid();
    private static readonly Guid Fork = Guid.NewGuid();

    /// <summary>Düğümleri bellekte tutan store (zincir seçimi ve sayfalama ortak koddan).</summary>
    private sealed class MemoryJournal : IJournalStore
    {
        private readonly List<(Guid Branch, JournalRow Row)> _rows = [];

        public ValueTask AppendAsync(JournalAppend append, CancellationToken ct)
        {
            _rows.Add((append.BranchId, new JournalRow(append.NodeId, append.TxnId, append.PrevTxnId, append.Events)));
            return ValueTask.CompletedTask;
        }

        public ValueTask<JournalPage> ReadAsync(JournalRead read, CancellationToken ct)
        {
            var rows = _rows.Where(r => r.Branch == read.BranchId && r.Row.NodeId >= read.MinNodeId && r.Row.NodeId < read.ExclusiveMaxNodeId)
                .Select(r => r.Row).OrderBy(r => r.NodeId).ThenByDescending(r => r.TxnId).ToList();
            return ValueTask.FromResult(JournalPaging.Page(rows, rawPageFull: false, read));
        }
    }

    private static Blob Events(long first, int count) =>
        FlowCodec.EncodeEvents(Enumerable.Range(0, count).Select(i => new HistoryEvent { EventId = first + i, EventType = EventType.WorkflowExecutionSignaled }));

    private static async Task Append(MemoryJournal journal, Guid branch, long node, long txn, long prev, int count) =>
        await journal.AppendAsync(new JournalAppend(Cell, Tree, branch, node, txn, prev, 0, Events(node, count)), TestContext.Current.CancellationToken);

    [Fact]
    public async Task Forked_branch_reads_the_shared_prefix_from_its_ancestor()
    {
        var journal = new MemoryJournal();
        await Append(journal, Base, 1, 10, 0, 3);   // 1..3
        await Append(journal, Base, 4, 20, 10, 2);  // 4..5 (çatal noktası 6)
        await Append(journal, Base, 6, 30, 20, 4);  // 6..9: atanın çataldan sonraki olayları, yeni dala ait değil
        await Append(journal, Fork, 6, 40, 20, 2);  // yeni dal: 6..7, atanın son düğümüne (20) bağlı
        await Append(journal, Fork, 6, 45, 99, 3);  // sahipsiz yazı: elenir

        var location = new JournalLocation(Tree, Fork, [new JournalAncestorRange(Base, 1, 6)]);
        var (events, lastTxn) = await JournalReader.ReadWithAnchorAsync(journal, Cell, location, 1, 8, TestContext.Current.CancellationToken);
        Assert.Equal(Enumerable.Range(1, 7).Select(i => (long)i), events.Select(e => e.EventId));
        Assert.Equal(40, lastTxn);

        // Yalnızca ortak kısım: reset'in yeniden kurma okuması; çapa yeni dalın ilk düğümünün prev'i olur.
        var (prefix, anchor) = await JournalReader.ReadWithAnchorAsync(journal, Cell, new JournalLocation(Tree, Base, []), 1, 6, TestContext.Current.CancellationToken);
        Assert.Equal(5, prefix.Count);
        Assert.Equal(20, anchor);

        // Bir düğüm başından okuma da dal sınırını aşar (çapasız: ilk düğümde en yüksek txn).
        Assert.Equal(new long[] { 4, 5, 6, 7 }, (await JournalReader.ReadAsync(journal, Cell, location, 4, 8, TestContext.Current.CancellationToken)).Select(e => e.EventId));
    }

    [Fact]
    public void Segments_follow_the_ancestors_then_the_branch_itself()
    {
        var older = Guid.NewGuid();
        var location = new JournalLocation(Tree, Fork, [new JournalAncestorRange(older, 1, 4), new JournalAncestorRange(Base, 4, 9)]);
        Assert.Equal(new[] { (older, 1L, 4L), (Base, 4L, 9L), (Fork, 9L, long.MaxValue) },
            location.Segments().Select(s => (s.Branch, s.BeginNode, s.EndNode)));
    }

    [Fact]
    public async Task Reset_of_a_reset_reads_across_two_ancestors_with_paging()
    {
        var journal = new MemoryJournal();
        var middle = Guid.NewGuid();
        await Append(journal, Base, 1, 10, 0, 3);    // 1..3
        await Append(journal, Base, 4, 11, 10, 3);   // 4..6 (atanın çataldan sonraki kısmı: okunmaz)
        await Append(journal, middle, 4, 20, 10, 2); // 4..5
        await Append(journal, middle, 6, 21, 20, 2); // 6..7 (ikinci çatal 6'da: okunmaz)
        await Append(journal, Fork, 6, 30, 20, 1);   // 6
        await Append(journal, Fork, 7, 31, 30, 1);   // 7

        var location = new JournalLocation(Tree, Fork, [new JournalAncestorRange(Base, 1, 4), new JournalAncestorRange(middle, 4, 6)]);
        var (events, lastTxn) = await JournalReader.ReadWithAnchorAsync(journal, Cell, location, 1, 8, TestContext.Current.CancellationToken, pageSize: 1);
        Assert.Equal(Enumerable.Range(1, 7).Select(i => (long)i), events.Select(e => e.EventId));
        Assert.Equal(31, lastTxn);

        // Yalnızca kendi dalından okuma: atalar atlanır.
        Assert.Equal(new long[] { 7 }, (await JournalReader.ReadAsync(journal, Cell, location, 7, 8, TestContext.Current.CancellationToken)).Select(e => e.EventId));
    }

    [Fact]
    public async Task Short_ancestor_is_reported_with_its_branch()
    {
        var journal = new MemoryJournal();
        await Append(journal, Base, 1, 10, 0, 2); // 1..2; ata 1..5 bekleniyor
        await Append(journal, Fork, 6, 20, 10, 1);
        var location = new JournalLocation(Tree, Fork, [new JournalAncestorRange(Base, 1, 6)]);
        var error = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            JournalReader.ReadAsync(journal, Cell, location, 1, 7, TestContext.Current.CancellationToken).AsTask());
        Assert.Contains(Base.ToString(), error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Non_contiguous_ancestors_in_a_run_record_are_refused()
    {
        var info = new Seyir.Protocol.Persistence.FlowInfo
        {
            RunId = Guid.NewGuid().ToString(),
            JournalTreeId = Google.Protobuf.ByteString.CopyFrom(Tree.ToByteArray()),
            JournalBranchId = Google.Protobuf.ByteString.CopyFrom(Fork.ToByteArray()),
        };
        info.JournalAncestors.Add(new Seyir.Protocol.Persistence.JournalAncestor
        {
            BranchId = Google.Protobuf.ByteString.CopyFrom(Base.ToByteArray()), BeginNode = 2, EndNode = 6,
        });
        Assert.Throws<InvalidOperationException>(() => JournalLocation.Of(info));
    }
}
