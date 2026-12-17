using System.Globalization;
using Temporalio.Api.Enums.V1;

namespace Seyir.Ui.Services;

/// <summary>
/// Workflow listesinin filtresi: alanlardan görünürlük sorgusu (Temporal sorgu dili) kurulur, böylece kullanıcının sorgu dilini
/// bilmesi gerekmez; kurulan sorgu sayfada gösterilir ve kopyalanabilir. Durum filtresi ayrıdır (<see cref="WorkflowQueries.Combine"/>):
/// durum sayıları aynı filtreyle <c>GROUP BY ExecutionStatus</c> sorgusundan gelir.
/// </summary>
/// <param name="WorkflowId">Workflow ID'sinin başı (<c>STARTS_WITH</c>).</param>
/// <param name="Type">Workflow tipi, tam ad.</param>
/// <param name="TaskQueue">Task queue, tam ad.</param>
/// <param name="Range">Başlangıç zamanı aralığı (<see cref="Ranges"/> anahtarlarından biri; boşsa sınır yok).</param>
/// <param name="Raw">Ek sorgu ifadesi (gelişmiş); olduğu gibi parantez içinde eklenir.</param>
public sealed record WorkflowFilter(string? WorkflowId = null, string? Type = null, string? TaskQueue = null, string? Range = null, string? Raw = null)
{
    /// <summary>Başlangıç zamanı seçenekleri: anahtar, etiket, süre.</summary>
    public static readonly IReadOnlyList<(string Key, string Label, TimeSpan Span)> Ranges =
    [
        ("15m", "Son 15 dk", TimeSpan.FromMinutes(15)),
        ("1h", "Son 1 saat", TimeSpan.FromHours(1)),
        ("24h", "Son 24 saat", TimeSpan.FromDays(1)),
        ("7d", "Son 7 gün", TimeSpan.FromDays(7)),
        ("30d", "Son 30 gün", TimeSpan.FromDays(30)),
    ];

    public bool IsEmpty => string.IsNullOrWhiteSpace(WorkflowId) && string.IsNullOrWhiteSpace(Type) && string.IsNullOrWhiteSpace(TaskQueue)
        && RangeSpan is null && string.IsNullOrWhiteSpace(Raw);

    /// <summary>Tanınan aralığın süresi; tanınmayan anahtar yok sayılır.</summary>
    public TimeSpan? RangeSpan => Ranges.FirstOrDefault(x => x.Key == Range) is { Key: not null } r ? r.Span : null;

    /// <summary>Alanların <c>AND</c> ile birleşimi; aralık <paramref name="now"/>'a göre mutlak zamana çevrilir. Filtre yoksa boş.</summary>
    public string Build(DateTimeOffset now)
    {
        var parts = new List<string>(5);
        if (!string.IsNullOrWhiteSpace(WorkflowId))
        {
            parts.Add($"WorkflowId STARTS_WITH {Quote(WorkflowId.Trim())}");
        }
        if (!string.IsNullOrWhiteSpace(Type))
        {
            parts.Add($"WorkflowType = {Quote(Type.Trim())}");
        }
        if (!string.IsNullOrWhiteSpace(TaskQueue))
        {
            parts.Add($"TaskQueue = {Quote(TaskQueue.Trim())}");
        }
        if (RangeSpan is { } span)
        {
            string since = (now - span).UtcDateTime.ToString("yyyy-MM-dd'T'HH:mm:ss'Z'", CultureInfo.InvariantCulture);
            parts.Add($"StartTime > '{since}'");
        }
        if (!string.IsNullOrWhiteSpace(Raw))
        {
            parts.Add(parts.Count == 0 ? Raw.Trim() : $"({Raw.Trim()})");
        }
        return string.Join(" AND ", parts);
    }

    /// <summary>Durum sayıları için: filtre + <c>GROUP BY ExecutionStatus</c>.</summary>
    public static string GroupByStatus(string filter) =>
        string.IsNullOrWhiteSpace(filter) ? "GROUP BY ExecutionStatus" : $"{filter} GROUP BY ExecutionStatus";

    /// <summary>Tek tırnaklı dizgi; içteki tırnak ikilenir (Temporal sorgu dili).</summary>
    public static string Quote(string value) => $"'{value.Replace("'", "''", StringComparison.Ordinal)}'";
}

/// <summary>Workflow durumlarının arayüzdeki Türkçe adı ve rengi.</summary>
public static class StatusText
{
    public static string Label(WorkflowExecutionStatus status) => status switch
    {
        WorkflowExecutionStatus.Running => "Çalışıyor",
        WorkflowExecutionStatus.Completed => "Tamamlandı",
        WorkflowExecutionStatus.Failed => "Hata",
        WorkflowExecutionStatus.Canceled => "İptal edildi",
        WorkflowExecutionStatus.Terminated => "Sonlandırıldı",
        WorkflowExecutionStatus.ContinuedAsNew => "Yeni run'la sürdü",
        WorkflowExecutionStatus.TimedOut => "Zaman aşımı",
        WorkflowExecutionStatus.Paused => "Duraklatıldı",
        _ => "Bilinmiyor",
    };

    /// <summary>Run kapanmamış: çalışıyor ya da duraklatılmış (Temporal: PAUSED da açık bir run'dır).</summary>
    public static bool IsOpen(WorkflowExecutionStatus? status) => status is WorkflowExecutionStatus.Running or WorkflowExecutionStatus.Paused;

    /// <summary>CSS renk sınıfının eki (<c>sy-pill--…</c>, <c>sy-chip</c> rengi).</summary>
    public static string Tone(WorkflowExecutionStatus status) => status switch
    {
        WorkflowExecutionStatus.Running => "running",
        WorkflowExecutionStatus.Completed => "ok",
        WorkflowExecutionStatus.Failed or WorkflowExecutionStatus.TimedOut => "fail",
        WorkflowExecutionStatus.Canceled or WorkflowExecutionStatus.Terminated or WorkflowExecutionStatus.Paused => "warn",
        WorkflowExecutionStatus.ContinuedAsNew => "violet",
        _ => "muted",
    };

    /// <summary>Renk değişkeni (çiplerde nokta rengi).</summary>
    public static string ColorVar(WorkflowExecutionStatus status) => Tone(status) switch
    {
        "running" => "var(--sy-running)",
        "ok" => "var(--sy-ok)",
        "fail" => "var(--sy-fail)",
        "warn" => "var(--sy-warn)",
        "violet" => "var(--sy-violet)",
        _ => "var(--sy-muted)",
    };
}
