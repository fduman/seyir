using System.Text.Json;
using System.Text.RegularExpressions;

namespace Seyir.Ui.Services;

/// <summary>
/// Yığın izinde workflow kodunun beklediği yer: SDK'nın bekleme çağrısı (<see cref="Call"/>) ve onu çağıran, kullanıcının kendi
/// kodundaki çerçeve (<see cref="At"/>, dosya yolları kısaltılmış; <see cref="Frame"/> olduğu gibi). Çağıran bulunamazsa ikisi de null.
/// </summary>
public sealed partial record WaitPoint(string Call, string? At, string? Frame)
{
    /// <summary>
    /// SDK'ların koşul bekleme çağrıları, yığın izinde görüldükleri biçimiyle. Python'un <c>__stack_trace</c>'i askıdaki
    /// coroutine'in yalnızca en üst çerçevesini verir (asyncio sınırı); <c>wait_condition</c> satırı orada görünmez.
    /// </summary>
    private static readonly (string Needle, string Call)[] WaitCalls =
    [
        ("Workflow.WaitConditionAsync", "Workflow.WaitConditionAsync"), // .NET
        ("io.temporal.workflow.Workflow.await", "Workflow.await"),      // Java
        (").Await", "workflow.Await"),                                  // Go: internal.(*workflowEnvironmentInterceptor).Await
        ("workflow.Await", "workflow.Await"),
        ("at condition (", "condition"),                                // TypeScript
        ("wait_condition", "workflow.wait_condition"),                  // Python (enhanced stack trace)
    ];

    /// <summary>SDK, çalışma zamanı ya da kütüphane çerçevesi: kullanıcının kodu değil.</summary>
    private static readonly string[] Library =
    [
        "Temporalio.", "System.", "Microsoft.", "@temporalio", "node_modules", "go.temporal.io", "runtime/", "io.temporal.",
        "java.", "site-packages", "/lib/python", "<anonymous>", "node:internal",
    ];

    /// <summary>Yığın izinde bir koşul beklemesi varsa onu döner; yoksa (iş bekleniyor, desteklenmeyen biçim) null.</summary>
    public static WaitPoint? Find(string? stackTrace)
    {
        if (string.IsNullOrWhiteSpace(stackTrace))
        {
            return null;
        }
        stackTrace = Unquote(stackTrace);
        var lines = stackTrace.Split('\n', StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries);
        for (int i = 0; i < lines.Length; i++)
        {
            foreach (var (needle, call) in WaitCalls)
            {
                if (!lines[i].Contains(needle, StringComparison.Ordinal))
                {
                    continue;
                }
                // Çağıran: bekleme çerçevesinden sonra (yığın en yeni çağrıyla başlar) kütüphaneye ait olmayan ilk çerçeve.
                string? at = lines.Skip(i + 1).Take(12).FirstOrDefault(l => IsFrame(l) && !Library.Any(p => l.Contains(p, StringComparison.Ordinal)));
                string? frame = at is null ? null : at.StartsWith("at ", StringComparison.Ordinal) ? at[3..] : at;
                return new WaitPoint(call, frame is null ? null : ShortPaths().Replace(frame, "$1"), frame);
            }
        }
        return null;
    }

    private static bool IsFrame(string line) => line.StartsWith("at ", StringComparison.Ordinal) || line.Contains(".go:", StringComparison.Ordinal)
        || line.StartsWith("File ", StringComparison.Ordinal) || line.Contains('(', StringComparison.Ordinal);

    /// <summary>Query cevabı arayüzde JSON olarak gelir (<c>"Task waiting at:\n   at …"</c>): metin bir JSON dizgisiyse çözülür.</summary>
    private static string Unquote(string text)
    {
        string trimmed = text.Trim();
        if (trimmed.Length < 2 || trimmed[0] != '"' || trimmed[^1] != '"')
        {
            return text;
        }
        try
        {
            return JsonSerializer.Deserialize<string>(trimmed) ?? text;
        }
        catch (JsonException)
        {
            return text;
        }
    }

    /// <summary>Dosya yolunun klasörleri atılır: <c>/app/src/workflow.ts:12:5</c> → <c>workflow.ts:12:5</c>.</summary>
    [GeneratedRegex(@"(?:[A-Za-z]:)?(?:[\\/][^\\/\s():]+)+[\\/]([^\\/\s():]+)")]
    private static partial Regex ShortPaths();
}

/// <summary>
/// Bekleyen workflow için worker'a sorulanlar (<c>__stack_trace</c> ve <c>__temporal_workflow_metadata</c>) ve sonuçları.
/// <see cref="Key"/> run ve geçmiş uzunluğudur: aynı bekleme için yeniden sorulmaz.
/// </summary>
public sealed record WaitProbe(string Key, bool Busy, WaitPoint? Point = null, Temporalio.Api.Sdk.V1.WorkflowMetadata? Meta = null, string? Note = null);
