using Seyir.Core.Ports;
using Temporalio.Api.History.V1;

namespace Seyir.Core.Flows;

/// <summary>Bir çalıştırmanın journal'ını olay listesi olarak okur (geçerli zincir, sahipsiz düğümler elenir).</summary>
public static class JournalReader
{
    /// <summary>
    /// [<paramref name="fromEventId"/>, <paramref name="exclusiveMaxEventId"/>) aralığındaki olaylar. Üst sınır
    /// flow'un <c>NextEventId</c>'sidir: commit edilmemiş (sahipsiz) bir sonraki düğüm okunmaz.
    /// </summary>
    public static async ValueTask<List<HistoryEvent>> ReadAsync(IJournalStore journal, CellId cell, Guid tree, Guid branch,
        long fromEventId, long exclusiveMaxEventId, CancellationToken ct, int pageSize = 100)
    {
        ArgumentNullException.ThrowIfNull(journal);
        var events = new List<HistoryEvent>();
        if (exclusiveMaxEventId <= fromEventId)
        {
            return events;
        }
        // Çapasız okuma ilk düğümde en yüksek txn'i seçer; baştan okumada çapa 0'dır (ilk düğümün prev'i).
        var read = new JournalRead(cell, tree, branch, fromEventId, exclusiveMaxEventId, pageSize, fromEventId == 1 ? 0 : null);
        long expected = fromEventId;
        while (true)
        {
            var page = await journal.ReadAsync(read, ct);
            foreach (var node in page.Nodes)
            {
                foreach (var e in FlowCodec.DecodeEvents(node.Events))
                {
                    if (e.EventId < expected || e.EventId >= exclusiveMaxEventId)
                    {
                        continue; // aralık dışı (ilk düğüm daha önce başlıyor olabilir)
                    }
                    if (e.EventId != expected)
                    {
                        throw new InvalidOperationException($"Journal {tree}/{branch}: expected event {expected}, found {e.EventId}.");
                    }
                    events.Add(e);
                    expected++;
                }
            }
            if (page.Next is not { } next)
            {
                if (expected != exclusiveMaxEventId)
                {
                    throw new InvalidOperationException($"Journal {tree}/{branch} ends at event {expected - 1}, expected {exclusiveMaxEventId - 1}.");
                }
                return events;
            }
            read = JournalPaging.NextRead(read, next);
        }
    }
}
