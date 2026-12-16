using System.Text;

namespace Seyir.Ui.Services;

/// <summary>Komut paletinin bir satırı: gidilecek adres (<see cref="Href"/>) ya da paletin kendisinin yapacağı iş (<see cref="Action"/>).</summary>
public sealed record PaletteItem(string Group, string Title, string Icon, string? Href = null, string? Action = null, string? Hint = null);

/// <summary>Son açılan bir workflow (tarayıcıda saklanır, <c>wwwroot/seyir.js</c>).</summary>
public sealed record RecentWorkflow(string Ns, string Id, string Run, string Type);

/// <summary>
/// Komut paletinin (Ctrl+K) içeriği ve araması. Saf: bileşen yalnızca çizer. Arama Türkçe harfleri sadeleştirir ("calisan"
/// "Çalışan"ı bulur); bütün kelimeler başlıkta, grupta ya da ipucunda geçmelidir; başlığın başında geçen önce gelir.
/// </summary>
public static class Palette
{
    public const int MaxRecent = 8;

    public static IReadOnlyList<PaletteItem> Items(string ns, IEnumerable<string> namespaces, IEnumerable<RecentWorkflow> recent, string query)
    {
        ArgumentNullException.ThrowIfNull(namespaces);
        ArgumentNullException.ThrowIfNull(recent);
        string q = (query ?? "").Trim();
        var open = new List<PaletteItem>();
        if (q.Length > 0)
        {
            // Yazılan metni kimlik olarak açma önerileri: aramaya takılmaz; eşleşen sayfa yoksa (büyük olasılıkla bir ID) en üstte.
            open.Add(new("Aç", $"Workflow aç: {q}", "workflows", Links.Workflow(ns, q, ""), Hint: "Bu ID'li workflow'un güncel run'ı"));
            open.Add(new("Aç", $"Workflow ID'si \"{q}\" ile başlayanlar", "filter", Links.Workflows(ns, new WorkflowFilter(WorkflowId: q))));
            open.Add(new("Aç", $"Task queue aç: {q}", "queue", Links.TaskQueue(ns, q)));
            open.Add(new("Aç", $"Schedule aç: {q}", "schedule", Links.Schedule(ns, q)));
        }
        var all = new List<PaletteItem>();
        foreach (var r in recent)
        {
            all.Add(new("Son açılanlar", r.Id, "history", Links.Workflow(r.Ns, r.Id, r.Run), Hint: r.Ns == ns ? r.Type : $"{r.Type} · {r.Ns}"));
        }
        all.Add(new("Git", "Workflow'lar", "workflows", Links.Workflows(ns)));
        foreach (var status in WorkflowQueries.Statuses)
        {
            all.Add(new("Git", $"Workflow'lar: {StatusText.Label(status)}", "filter", Links.Workflows(ns, new WorkflowFilter(), WorkflowQueries.NameOf(status))));
        }
        all.Add(new("Git", "Activity'ler", "activity", Links.Activities(ns)));
        all.Add(new("Git", "Schedule'lar", "schedule", Links.Schedules(ns)));
        all.Add(new("Git", "Toplu işlemler", "batch", Links.Batches(ns), Hint: "Batch işleri ve ilerlemeleri"));
        all.Add(new("Git", "Task queue'lar", "queue", Links.TaskQueues(ns)));
        all.Add(new("Git", "Worker'lar", "worker", Links.Workers(ns)));
        all.Add(new("Git", "Namespace ayrıntısı", "namespaces", Links.Namespace(ns), Hint: ns));
        all.Add(new("Git", "Namespace'ler", "namespaces", Links.Namespaces));
        all.Add(new("Git", "Nexus endpoint'leri", "nexus", Links.Nexus));
        all.Add(new("Git", "Küme", "cluster", Links.Cluster, Hint: "Darboğazlar ve düğüm yükü"));
        foreach (var name in namespaces.Where(n => n != ns))
        {
            all.Add(new("Namespace değiştir", name, "namespaces", Links.Workflows(name)));
        }
        all.Add(new("Ayar", "Tema: koyu", "moon", Action: "theme:dark"));
        all.Add(new("Ayar", "Tema: açık", "sun", Action: "theme:light"));
        all.Add(new("Ayar", "Tema: sistem", "monitor", Action: "theme:system"));
        all.Add(new("Ayar", "Saat: yerel", "clock", Action: "clock:local"));
        all.Add(new("Ayar", "Saat: UTC", "clock", Action: "clock:utc"));
        var matches = Filter(all, q).ToList();
        return matches.Count > 0 ? [.. matches, .. open] : open;
    }

    public static IEnumerable<PaletteItem> Filter(IEnumerable<PaletteItem> items, string query)
    {
        string[] terms = Fold(query).Split(' ', StringSplitOptions.RemoveEmptyEntries);
        if (terms.Length == 0)
        {
            return items;
        }
        return items
            .Select((item, index) => (item, index, title: Fold(item.Title), rest: Fold($"{item.Group} {item.Hint}")))
            .Where(x => terms.All(t => x.title.Contains(t, StringComparison.Ordinal) || x.rest.Contains(t, StringComparison.Ordinal)))
            .OrderBy(x => x.title.StartsWith(terms[0], StringComparison.Ordinal) ? 0 : x.title.Contains(terms[0], StringComparison.Ordinal) ? 1 : 2)
            .ThenBy(x => x.index)
            .Select(x => x.item);
    }

    /// <summary>Küçük harf ve Türkçe harflerin sade karşılığı (ı→i, ş→s, ğ→g, ü→u, ö→o, ç→c; İ→i).</summary>
    public static string Fold(string text)
    {
        var sb = new StringBuilder(text?.Length ?? 0);
        foreach (char c in text ?? "")
        {
            if (c is '\'' or '’')
            {
                continue; // "workflowlar" "Workflow'lar"ı bulsun
            }
            sb.Append(c switch
            {
                'ı' or 'I' or 'İ' or 'i' => 'i',
                'ş' or 'Ş' => 's',
                'ğ' or 'Ğ' => 'g',
                'ü' or 'Ü' => 'u',
                'ö' or 'Ö' => 'o',
                'ç' or 'Ç' => 'c',
                _ => char.ToLowerInvariant(c),
            });
        }
        return sb.ToString();
    }

    /// <summary>Son açılanlara ekler: aynı workflow öne alınır, liste <see cref="MaxRecent"/> ile sınırlı.</summary>
    public static IReadOnlyList<RecentWorkflow> Remember(IReadOnlyList<RecentWorkflow> recent, RecentWorkflow opened)
    {
        ArgumentNullException.ThrowIfNull(recent);
        return [opened, .. recent.Where(r => !(r.Ns == opened.Ns && r.Id == opened.Id)).Take(MaxRecent - 1)];
    }
}
