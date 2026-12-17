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
    private static readonly JournalAncestorRange[] NoAncestors = [];

    /// <summary>Run kaydındaki yer. Atalar bitişik olmalı: ilki 1'den başlar, her biri bir öncekinin bittiği yerden.</summary>
    public static JournalLocation Of(FlowInfo info)
    {
        ArgumentNullException.ThrowIfNull(info);
        var tree = new Guid(info.JournalTreeId.Span);
        var branch = new Guid(info.JournalBranchId.Span);
        if (info.JournalAncestors.Count == 0)
        {
            return new JournalLocation(tree, branch, NoAncestors);
        }
        var ancestors = new JournalAncestorRange[info.JournalAncestors.Count];
        long begin = 1;
        for (int i = 0; i < ancestors.Length; i++)
        {
            var a = info.JournalAncestors[i];
            if (a.BeginNode != begin || a.EndNode <= a.BeginNode)
            {
                throw new InvalidOperationException($"Run {info.RunId} has non-contiguous journal ancestors at [{a.BeginNode}, {a.EndNode}).");
            }
            ancestors[i] = new JournalAncestorRange(new Guid(a.BranchId.Span), a.BeginNode, a.EndNode);
            begin = a.EndNode;
        }
        return new JournalLocation(tree, branch, ancestors);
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

/// <summary>Bütün okunan bir journal düğümü ve zincirdeki yeri (kendi txn'i ve bağlı olduğu önceki txn).</summary>
public sealed record WholeJournalNode(JournalNode Node, long TxnId, long PrevTxnId);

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
        var events = new List<HistoryEvent>();
        long? lastTxn = await ReadNodesCoreAsync(journal, cell, location, fromEventId, exclusiveMaxEventId, pageSize,
            (kept, _, _) => events.AddRange(kept), ct);
        return (events, lastTxn);
    }

    /// <summary>
    /// [1, <paramref name="exclusiveMaxEventId"/>) düğüm düğüm (reset'in yeniden kurması için) ve son düğümün txn'i. Üst
    /// sınır bir düğümün ortasına düşüyorsa reset reddedilir: yeni dal bir düğümün yarısını paylaşamaz.
    /// </summary>
    public static async ValueTask<(List<JournalNode> Nodes, long? LastTxnId)> ReadNodesAsync(IJournalStore journal, CellId cell,
        JournalLocation location, long exclusiveMaxEventId, CancellationToken ct, int pageSize = 100)
    {
        var nodes = new List<JournalNode>();
        // ReSharper disable once ParameterOnlyUsedForPreconditionCheck.Local
        long? lastTxn = await ReadNodesCoreAsync(journal, cell, location, 1, exclusiveMaxEventId, pageSize, (kept, overflow, _) =>
        {
            if (overflow)
            {
                throw new ResetRefusedException($"Reset point {exclusiveMaxEventId} is not at a journal node boundary.");
            }
            if (kept.Count > 0)
            {
                nodes.Add(new JournalNode(kept[0].EventId, kept));
            }
        }, ct);
        return (nodes, lastTxn);
    }

    /// <summary>
    /// [<paramref name="fromEventId"/>, <paramref name="exclusiveMaxEventId"/>) aralığında bütünüyle kalan düğümler
    /// (history sayfaları için): <paramref name="fromEventId"/>'den önce başlayan düğüm atlanır, üst sınırı aşan düğüm
    /// alınmaz. Aralıkta bütün düğüm yoksa boş liste.
    /// </summary>
    /// <remarks>
    /// <paramref name="anchorTxnId"/> verilirse ilk düğüm o txn'e bağlı olmalıdır (zincir tam bilinir). Verilmezse ilk
    /// düğümde en yüksek txn seçilir: bu, başarısız bir yazının sahipsiz düğümü olabilir. Çağıran sonucu bilinen bir txn'e
    /// karşı doğrulamalıdır (ör. son düğümün txn'i); aralık eksik ya da kopuk dönebilir, hata verilmez.
    /// </remarks>
    public static async ValueTask<List<WholeJournalNode>> ReadWholeNodesAsync(IJournalStore journal, CellId cell, JournalLocation location,
        long fromEventId, long exclusiveMaxEventId, long? anchorTxnId, CancellationToken ct, int pageSize = 100, bool keepStraddling = false)
    {
        var nodes = new List<WholeJournalNode>();
        try
        {
            await ReadNodesCoreAsync(journal, cell, location, fromEventId, exclusiveMaxEventId, pageSize, (kept, overflow, row) =>
        {
            // keepStraddling: üst sınır anlamlıdır (workflow task'ın başlatma olayı); onu aşan düğüm kırpılıp alınır.
            if ((!overflow || keepStraddling) && kept.Count > 0)
            {
                nodes.Add(new WholeJournalNode(new JournalNode(kept[0].EventId, kept), row.TxnId, row.PrevTxnId));
            }
        }, ct, alignToNode: true, anchorTxnId);
        }
        catch (ChainBrokenException)
        {
            // Okunan kısım döner; doğrulamayı çağıran yapar.
        }
        return nodes;
    }

    private sealed class ChainBrokenException : Exception;

    /// <summary>
    /// Okumanın çekirdeği: her geçerli düğümün aralıktaki olayları <paramref name="onNode"/>'a verilir (ikinci değer:
    /// düğüm okumanın üst sınırını aşıyor). Okunan son düğümün txn'ini döner. <paramref name="alignToNode"/>: başlangıç
    /// bir düğümün ortasında olabilir; okuma ondan sonraki ilk düğümle başlar (aralıkta düğüm yoksa hata değil).
    /// </summary>
    private static async ValueTask<long?> ReadNodesCoreAsync(IJournalStore journal, CellId cell, JournalLocation location,
        long fromEventId, long exclusiveMaxEventId, int pageSize, Action<List<HistoryEvent>, bool, JournalRow> onNode, CancellationToken ct,
        bool alignToNode = false, long? anchorTxnId = null)
    {
        ArgumentNullException.ThrowIfNull(journal);
        ArgumentNullException.ThrowIfNull(location);
        if (exclusiveMaxEventId <= fromEventId)
        {
            return null;
        }
        // Çapasız okuma ilk düğümde en yüksek txn'i seçer; baştan okumada çapa 0'dır (ilk düğümün prev'i). Dal sınırında
        // çapa taşınır: yeni dalın ilk düğümü atanın son düğümüne bağlıdır.
        long? anchor = anchorTxnId ?? (fromEventId == 1 ? 0 : null);
        long? lastTxn = null;
        long expected = fromEventId;
        bool any = false; // bir düğümün olayı alındı mı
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
                    var kept = new List<HistoryEvent>();
                    bool overflow = false;
                    foreach (var e in FlowCodec.DecodeEvents(node.Events))
                    {
                        if (alignToNode && !any && e.EventId > expected && e.EventId < max)
                        {
                            expected = e.EventId; // başlangıcı içeren düğüm atlandı (store onu vermez): bu düğümden başla
                        }
                        if (e.EventId < expected || e.EventId >= max)
                        {
                            // Aralık dışı: atanın sınırı aşan düğümü (çatal noktasından sonraki olaylar dalın değil). Okuma
                            // bir düğüm başından başlamalı; store'lar ondan önce başlayan düğümü vermez.
                            overflow |= e.EventId >= exclusiveMaxEventId;
                            continue;
                        }
                        if (e.EventId != expected && alignToNode)
                        {
                            throw new ChainBrokenException(); // sahipsiz bir dalın ortası: çağıran doğrular
                        }
                        if (e.EventId != expected)
                        {
                            throw new InvalidOperationException($"Journal {location.Tree}/{segment.Branch}: expected event {expected}, found {e.EventId}.");
                        }
                        kept.Add(e);
                        any = true;
                        expected++;
                    }
                    onNode(kept, overflow, node);
                }
                if (page.Next is not { } next)
                {
                    break;
                }
                read = JournalPaging.NextRead(read, next);
            }
            if (max < exclusiveMaxEventId && expected != max && !alignToNode)
            {
                // Ata beklenen yere kadar gitmiyor: hangi dalda eksik olduğunu söyle.
                throw new InvalidOperationException($"Journal {location.Tree}/{segment.Branch} ends at event {expected - 1}, expected {max - 1}.");
            }
            anchor = lastTxn ?? anchor;
        }
        if (expected != exclusiveMaxEventId && !alignToNode)
        {
            throw new InvalidOperationException($"Journal {location.Tree}/{location.Branch} ends at event {expected - 1}, expected {exclusiveMaxEventId - 1}.");
        }
        return lastTxn;
    }
}
