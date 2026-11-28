using Seyir.Core.Ports;
using Seyir.Protocol.Persistence;
using Temporalio.Api.History.V1;

namespace Seyir.Core.Flows;

/// <summary>Bir dalın atası: [<see cref="BeginNode"/>, <see cref="EndNode"/>) düğümleri bu daldan okunur.</summary>
public readonly record struct JournalAncestorRange(Guid Branch, long BeginNode, long EndNode);

/// <summary>
/// Bir run'ın journal'ının yeri (Temporal: branch token): ağaç, dal ve dalın ataları. Reset'le çatallanmış dalın
/// ortak kısmı atalardan, kalanı dalın kendisinden okunur.
/// </summary>
public sealed record JournalLocation(Guid Tree, Guid Branch, IReadOnlyList<JournalAncestorRange> Ancestors)
{
    public static JournalLocation Of(FlowInfo info)
    {
        ArgumentNullException.ThrowIfNull(info);
        return new JournalLocation(new Guid(info.JournalTreeId.Span), new Guid(info.JournalBranchId.Span),
            [.. info.JournalAncestors.Select(a => new JournalAncestorRange(new Guid(a.BranchId.Span), a.BeginNode, a.EndNode))]);
    }

    /// <summary>Okunacak parçalar: atalar, sonra dalın kendi düğümleri (sonsuza kadar).</summary>
    public IEnumerable<JournalAncestorRange> Segments()
    {
        long begin = 1;
        foreach (var a in Ancestors)
        {
            yield return a;
            begin = a.EndNode;
        }
        yield return new JournalAncestorRange(Branch, begin, long.MaxValue);
    }
}

/// <summary>Bir çalıştırmanın journal'ını olay listesi olarak okur (geçerli zincir, sahipsiz düğümler elenir).</summary>
public static class JournalReader
{
    /// <summary>Atası olmayan bir daldan okur.</summary>
    public static ValueTask<List<HistoryEvent>> ReadAsync(IJournalStore journal, CellId cell, Guid tree, Guid branch,
        long fromEventId, long exclusiveMaxEventId, CancellationToken ct, int pageSize = 100) =>
        ReadAsync(journal, cell, new JournalLocation(tree, branch, []), fromEventId, exclusiveMaxEventId, ct, pageSize);

    /// <summary>
    /// [<paramref name="fromEventId"/>, <paramref name="exclusiveMaxEventId"/>) aralığındaki olaylar. Üst sınır
    /// flow'un <c>NextEventId</c>'sidir: commit edilmemiş (sahipsiz) bir sonraki düğüm okunmaz.
    /// </summary>
    public static async ValueTask<List<HistoryEvent>> ReadAsync(IJournalStore journal, CellId cell, JournalLocation location,
        long fromEventId, long exclusiveMaxEventId, CancellationToken ct, int pageSize = 100) =>
        (await ReadWithAnchorAsync(journal, cell, location, fromEventId, exclusiveMaxEventId, ct, pageSize)).Events;

    /// <summary>
    /// Olaylar ve okunan son geçerli düğümün txn'i (zincir çapası; okunan düğüm yoksa null). Reset, yeni dalın ilk
    /// düğümünü bu txn'e bağlar: okuma 1. olaydan başladığı için çapa sahipsiz bir yazıya düşmez.
    /// </summary>
    public static async ValueTask<(List<HistoryEvent> Events, long? LastTxnId)> ReadWithAnchorAsync(IJournalStore journal, CellId cell,
        JournalLocation location, long fromEventId, long exclusiveMaxEventId, CancellationToken ct, int pageSize = 100)
    {
        ArgumentNullException.ThrowIfNull(journal);
        ArgumentNullException.ThrowIfNull(location);
        var events = new List<HistoryEvent>();
        if (exclusiveMaxEventId <= fromEventId)
        {
            return (events, null);
        }
        // Çapasız okuma ilk düğümde en yüksek txn'i seçer; baştan okumada çapa 0'dır (ilk düğümün prev'i). Dal sınırında
        // çapa taşınır: yeni dalın ilk düğümü atanın son düğümüne bağlıdır.
        long? anchor = fromEventId == 1 ? 0 : null;
        long? lastTxn = null;
        long expected = fromEventId;
        foreach (var segment in location.Segments())
        {
            long min = Math.Max(fromEventId, segment.BeginNode);
            long max = Math.Min(exclusiveMaxEventId, segment.EndNode);
            if (min >= max)
            {
                continue;
            }
            var read = new JournalRead(cell, location.Tree, segment.Branch, min, max, pageSize, anchor);
            while (true)
            {
                var page = await journal.ReadAsync(read, ct);
                foreach (var node in page.Nodes)
                {
                    lastTxn = node.TxnId;
                    foreach (var e in FlowCodec.DecodeEvents(node.Events))
                    {
                        if (e.EventId < expected || e.EventId >= max)
                        {
                            continue; // aralık dışı (ilk düğüm daha önce başlıyor olabilir)
                        }
                        if (e.EventId != expected)
                        {
                            throw new InvalidOperationException($"Journal {location.Tree}/{segment.Branch}: expected event {expected}, found {e.EventId}.");
                        }
                        events.Add(e);
                        expected++;
                    }
                }
                if (page.Next is not { } next)
                {
                    break;
                }
                read = JournalPaging.NextRead(read, next);
            }
            anchor = lastTxn ?? anchor;
        }
        if (expected != exclusiveMaxEventId)
        {
            throw new InvalidOperationException($"Journal {location.Tree}/{location.Branch} ends at event {expected - 1}, expected {exclusiveMaxEventId - 1}.");
        }
        return (events, lastTxn);
    }
}
