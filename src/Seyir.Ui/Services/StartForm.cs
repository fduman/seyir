using System.Globalization;
using System.Text;
using System.Text.RegularExpressions;
using Google.Protobuf.WellKnownTypes;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.History.V1;

namespace Seyir.Ui.Services;

/// <summary>Workflow başlatma formunun alanları (metin olarak: kullanıcının yazdığı gibi).</summary>
public sealed class StartDraft
{
    public string WorkflowId { get; set; } = "";
    public string Type { get; set; } = "";
    public string TaskQueue { get; set; } = "";
    public string Input { get; set; } = "";
    public bool Spread { get; set; }
    public string RunTimeout { get; set; } = "";
    public string ExecutionTimeout { get; set; } = "";
    public string TaskTimeout { get; set; } = "";
    public WorkflowIdReusePolicy ReusePolicy { get; set; }
    public WorkflowIdConflictPolicy ConflictPolicy { get; set; }

    /// <summary>Gönderilen değerlerin özeti: aynıysa yeniden gönderme aynı istek kimliğini taşır.</summary>
    public string Fingerprint() => string.Join('\u001f', WorkflowId.Trim(), Type.Trim(), TaskQueue.Trim(), Input, Spread, RunTimeout, ExecutionTimeout,
        TaskTimeout, ReusePolicy, ConflictPolicy);

    /// <summary>Girdi JSON'a çevrilemedi (ör. <c>binary/protobuf</c>): "benzerini başlat"ta alan boş kalır.</summary>
    public bool InputNotCopied { get; set; }
}

/// <summary>Başlatma formunun saf kısmı: süre biçimi, önerilen ID, "benzerini başlat" dolgusu, CLI komutu.</summary>
public static partial class StartForm
{
    public static readonly IReadOnlyList<(WorkflowIdReusePolicy Value, string Label)> ReusePolicies =
    [
        (WorkflowIdReusePolicy.Unspecified, "Sunucu varsayılanı (kapanmışsa izin ver)"),
        (WorkflowIdReusePolicy.AllowDuplicate, "Kapanmış run varsa izin ver"),
        (WorkflowIdReusePolicy.AllowDuplicateFailedOnly, "Yalnızca başarısız kapandıysa izin ver"),
        (WorkflowIdReusePolicy.RejectDuplicate, "Bu ID bir kez kullanılır"),
    ];

    public static readonly IReadOnlyList<(WorkflowIdConflictPolicy Value, string Label)> ConflictPolicies =
    [
        (WorkflowIdConflictPolicy.Unspecified, "Sunucu varsayılanı (hata ver)"),
        (WorkflowIdConflictPolicy.Fail, "Hata ver"),
        (WorkflowIdConflictPolicy.UseExisting, "Çalışan run'ı kullan"),
        (WorkflowIdConflictPolicy.TerminateExisting, "Çalışan run'ı sonlandırıp yenisini başlat"),
    ];

    /// <summary>Önerilen workflow ID: taban ad (tip ya da kopyalanan ID) + kısa rastgele ek.</summary>
    public static string SuggestId(string? baseName)
    {
        string root = string.IsNullOrWhiteSpace(baseName) ? "workflow" : baseName.Trim();
        // UUIDv7'nin ilk haneleri zaman damgası (dakikalar boyunca aynı); rastgele kısım sondadır.
        return $"{root}-{Guid.CreateVersion7().ToString("N")[^8..]}";
    }

    /// <summary>
    /// Süre: Go/Temporal CLI biçimi (<c>90s</c>, <c>10m</c>, <c>1h30m</c>, <c>2d</c>, <c>500ms</c>); boşsa yok (sunucu varsayılanı).
    /// Geçersizse <see cref="FormatException"/>.
    /// </summary>
    public static TimeSpan? ParseDuration(string? text)
    {
        if (string.IsNullOrWhiteSpace(text))
        {
            return null;
        }
        string s = text.Trim().Replace(" ", "", StringComparison.Ordinal);
        var parts = DurationPart().Matches(s);
        if (parts.Count == 0 || parts.Sum(m => m.Length) != s.Length)
        {
            throw new FormatException($"\"{text.Trim()}\" süre değil: 90s, 10m, 1h30m, 2d gibi yazın.");
        }
        var total = TimeSpan.Zero;
        foreach (Match m in parts)
        {
            double value = double.Parse(m.Groups[1].Value, CultureInfo.InvariantCulture);
            total += m.Groups[2].Value switch
            {
                "d" => TimeSpan.FromDays(value),
                "h" => TimeSpan.FromHours(value),
                "m" => TimeSpan.FromMinutes(value),
                "s" => TimeSpan.FromSeconds(value),
                _ => TimeSpan.FromMilliseconds(value),
            };
        }
        return total <= TimeSpan.Zero ? throw new FormatException("Süre sıfırdan büyük olmalı.") : total;
    }

    /// <summary>Sürenin form ve CLI biçimi (<c>1h30m</c>); yoksa boş.</summary>
    public static string FormatDuration(TimeSpan? duration)
    {
        if (duration is not { } d || d <= TimeSpan.Zero)
        {
            return "";
        }
        var text = new StringBuilder();
        if (d.Days > 0 && d.TotalHours % 24 == 0)
        {
            return $"{(long)d.TotalDays}d";
        }
        if ((long)d.TotalHours > 0) { text.Append(CultureInfo.InvariantCulture, $"{(long)d.TotalHours}h"); }
        if (d.Minutes > 0) { text.Append(CultureInfo.InvariantCulture, $"{d.Minutes}m"); }
        if (d.Seconds > 0) { text.Append(CultureInfo.InvariantCulture, $"{d.Seconds}s"); }
        if (d.Milliseconds > 0) { text.Append(CultureInfo.InvariantCulture, $"{d.Milliseconds}ms"); }
        return text.ToString();
    }

    /// <summary>"Benzerini başlat": başlangıç olayından form (ID yeni önerilir; politikalar varsayılan).</summary>
    public static StartDraft Like(string workflowId, WorkflowExecutionStartedEventAttributes started)
    {
        ArgumentNullException.ThrowIfNull(started);
        var (input, spread, copied) = ArgsText(started.Input);
        return new StartDraft
        {
            WorkflowId = SuggestId(workflowId),
            Type = started.WorkflowType?.Name ?? "",
            TaskQueue = started.TaskQueue?.Name ?? "",
            Input = input,
            Spread = spread,
            InputNotCopied = !copied,
            RunTimeout = FormatDuration(started.WorkflowRunTimeout?.ToTimeSpan()),
            ExecutionTimeout = FormatDuration(started.WorkflowExecutionTimeout?.ToTimeSpan()),
            // 10 sn sunucu varsayılanıdır: forma yazılmaz.
            TaskTimeout = started.WorkflowTaskTimeout?.ToTimeSpan() is { } t && t != TimeSpan.FromSeconds(10) ? FormatDuration(t) : "",
        };
    }

    /// <summary>
    /// Payload'ların forma yazılan JSON'u: tek argüman olduğu gibi, birden çoksa dizi (ayrı argümanlar). JSON olmayan
    /// (<c>json/plain</c> ya da <c>binary/null</c> dışında) bir argüman varsa kopyalanmaz.
    /// </summary>
    public static (string Text, bool Spread, bool Copied) ArgsText(Payloads? payloads)
    {
        if (payloads is null || payloads.Payloads_.Count == 0)
        {
            return ("", false, true);
        }
        var parts = new List<string>();
        foreach (var p in payloads.Payloads_)
        {
            string encoding = p.Metadata.TryGetValue("encoding", out var e) ? e.ToStringUtf8() : "";
            switch (encoding)
            {
                case "json/plain":
                    parts.Add(p.Data.ToStringUtf8());
                    break;
                case "binary/null":
                    parts.Add("null");
                    break;
                default:
                    return ("", false, false);
            }
        }
        return parts.Count == 1 ? (parts[0], false, true) : ($"[{string.Join(", ", parts)}]", true, true);
    }

    /// <summary>Formun Temporal CLI karşılığı (<c>temporal workflow start</c>).</summary>
    public static CliCommand Cli(UiOptions options, string ns, StartDraft draft) => CliCommands.ForStart(options, ns, CliArguments(draft));

    /// <summary>Başlatma bayrakları (<c>workflow start</c>, <c>signal-with-start</c> ve <c>execute-update-with-start</c> için ortak).</summary>
    internal static string CliArguments(StartDraft draft)
    {
        ArgumentNullException.ThrowIfNull(draft);
        var args = new StringBuilder();
        args.Append("--workflow-id ").Append(CliCommands.Quote(Or(draft.WorkflowId, "<workflow-id>")));
        args.Append(" --type ").Append(CliCommands.Quote(Or(draft.Type, "<tip>")));
        args.Append(" --task-queue ").Append(CliCommands.Quote(Or(draft.TaskQueue, "<task-queue>")));
        foreach (string input in CliInputs(draft))
        {
            args.Append(" --input ").Append(CliCommands.Quote(input));
        }
        Flag(args, "--run-timeout", draft.RunTimeout);
        Flag(args, "--execution-timeout", draft.ExecutionTimeout);
        Flag(args, "--task-timeout", draft.TaskTimeout);
        if (draft.ReusePolicy != WorkflowIdReusePolicy.Unspecified)
        {
            args.Append(" --id-reuse-policy ").Append(draft.ReusePolicy switch
            {
                WorkflowIdReusePolicy.AllowDuplicate => "AllowDuplicate",
                WorkflowIdReusePolicy.AllowDuplicateFailedOnly => "AllowDuplicateFailedOnly",
                WorkflowIdReusePolicy.RejectDuplicate => "RejectDuplicate",
                _ => "TerminateIfRunning",
            });
        }
        if (draft.ConflictPolicy != WorkflowIdConflictPolicy.Unspecified)
        {
            args.Append(" --id-conflict-policy ").Append(draft.ConflictPolicy switch
            {
                WorkflowIdConflictPolicy.UseExisting => "UseExisting",
                WorkflowIdConflictPolicy.TerminateExisting => "TerminateExisting",
                _ => "Fail",
            });
        }
        return args.ToString();
    }

    internal static List<string> CliInputs(StartDraft draft) => CliInputs(draft.Input, draft.Spread);

    internal static List<string> CliInputs(string input, bool spread)
    {
        if (string.IsNullOrWhiteSpace(input))
        {
            return [];
        }
        try
        {
            var payloads = SeyirApi.JsonArgs(input, spread);
            return payloads is null ? [] : [.. payloads.Payloads_.Select(p => p.Data.ToStringUtf8())];
        }
        catch (Exception e) when (e is FormatException or System.Text.Json.JsonException)
        {
            return [input.Trim()];
        }
    }

    /// <summary>Boş değilse bayrak; <paramref name="raw"/> değilse boşluklar atılır (süreler: "1h 30m" → "1h30m").</summary>
    internal static void Flag(StringBuilder args, string name, string value, bool raw = false)
    {
        if (!string.IsNullOrWhiteSpace(value))
        {
            string text = raw ? value.Trim() : value.Trim().Replace(" ", "", StringComparison.Ordinal);
            args.Append(' ').Append(name).Append(' ').Append(CliCommands.Quote(text));
        }
    }

    private static string Or(string value, string placeholder) => string.IsNullOrWhiteSpace(value) ? placeholder : value.Trim();

    internal static Duration? ToDuration(TimeSpan? value) => value is { } v ? Duration.FromTimeSpan(v) : null;

    [GeneratedRegex(@"(\d+(?:\.\d+)?)(ms|d|h|m|s)", RegexOptions.CultureInvariant)]
    private static partial Regex DurationPart();
}

/// <summary>Başlatma hatalarının açıklaması.</summary>
public static class StartText
{
    public static (string Title, string Detail, bool Existing) Explain(Grpc.Core.RpcException e)
    {
        ArgumentNullException.ThrowIfNull(e);
        return e.StatusCode switch
        {
            Grpc.Core.StatusCode.AlreadyExists => ("Bu ID kullanılamıyor",
                $"{e.Status.Detail} Başka bir ID seçin ya da ID politikalarını değiştirin.", true),
            Grpc.Core.StatusCode.NotFound => ("Namespace bulunamadı", e.Status.Detail, false),
            Grpc.Core.StatusCode.InvalidArgument => ("Sunucu isteği reddetti", e.Status.Detail, false),
            _ => ("Başlatılamadı", UiErrors.Of(e), false),
        };
    }
}
