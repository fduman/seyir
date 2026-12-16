using System.Globalization;
using System.Text;

namespace Seyir.Ui.Services;

/// <summary>Bir CLI komutu: ne yaptığı ve kopyalanacak satır.</summary>
public sealed record CliCommand(string Label, string Text, string? Hint = null);

/// <summary>
/// Arayüzde görülen şeyin Temporal CLI (<c>temporal</c>) karşılığı: Seyir Temporal API'sini konuştuğu için aynı komutlar
/// çalışır. Komutlar arayüzün bağlandığı adresi (<see cref="UiOptions.CliAddress"/>) ve namespace'i taşır; değerler POSIX
/// kabuğu (bash, zsh, sh) için tırnaklanır (yalnızca gerekirse, tek tırnakla). PowerShell ve cmd için güvenli değildir:
/// <see cref="Unsafe"/> değerlerde arayüz uyarı gösterir. Değiştiren komutlar (signal, iptal, sonlandırma, reset) kopyalanır,
/// arayüzden çalıştırılmaz.
/// </summary>
public static class CliCommands
{
    public static IReadOnlyList<CliCommand> ForWorkflow(UiOptions options, string ns, string workflowId, string runId, bool running,
        long? resetEventId = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        string target = $"--workflow-id {Quote(workflowId)}" + (string.IsNullOrEmpty(runId) ? "" : $" --run-id {Quote(runId)}");
        var list = new List<CliCommand>
        {
            new("Ayrıntı", Build(options, ns, "workflow describe", target)),
            new("Geçmiş", Build(options, ns, "workflow show", target + (running ? " --follow" : "")), running ? "Yeni olayları izler (--follow)." : null),
            new("Geçmişi JSON olarak", Build(options, ns, "workflow show", target + " --output json")),
            new("Query çalıştır", Build(options, ns, "workflow query", $"{target} --type <query-adı> --input '{{}}'"), "<query-adı> ve girdiyi doldurun; girdi yoksa --input'u silin."),
        };
        if (running)
        {
            list.Add(new("Yığın izi", Build(options, ns, "workflow stack", target), "Worker'dan workflow'un o anki yığın izini ister (worker çalışıyor olmalı)."));
            list.Add(new("Update gönder", Build(options, ns, "workflow update execute", $"--workflow-id {Quote(workflowId)} --name <update-adı> --input '{{}}'"),
                "Tamamlanana kadar bekler; <update-adı> ve girdiyi doldurun."));
            list.Add(new("Signal gönder", Build(options, ns, "workflow signal", $"--workflow-id {Quote(workflowId)} --name <signal-adı> --input '{{}}'"),
                "<signal-adı> ve girdiyi doldurun."));
            list.Add(new("Duraklat", Build(options, ns, "workflow pause", target + " --reason " + Quote("arayüzden")),
                "Temporal CLI'da deneysel; duraklatılmış workflow'u devam ettirmek için: workflow unpause."));
            list.Add(new("Devam ettir", Build(options, ns, "workflow unpause", target + " --reason " + Quote("arayüzden"))));
            list.Add(new("İptal iste", Build(options, ns, "workflow cancel", target)));
            list.Add(new("Sonlandır", Build(options, ns, "workflow terminate", target + " --reason " + Quote("arayüzden"))));
        }
        list.Add(resetEventId is { } eventId
            ? new("Reset (son workflow task'ına)", Build(options, ns, "workflow reset",
                $"{target} --event-id {eventId.ToString(CultureInfo.InvariantCulture)} --reason {Quote("arayüzden")}"))
            : new("Reset (son workflow task'ına)", Build(options, ns, "workflow reset", $"{target} --type LastWorkflowTask --reason {Quote("arayüzden")}")));
        return list;
    }

    public static IReadOnlyList<CliCommand> ForWorkflowList(UiOptions options, string ns, string? query)
    {
        ArgumentNullException.ThrowIfNull(options);
        string filter = string.IsNullOrWhiteSpace(query) ? "" : $"--query {Quote(query)}";
        return
        [
            new("Listele", Build(options, ns, "workflow list", filter)),
            new("Say", Build(options, ns, "workflow count", filter)),
        ];
    }

    public static IReadOnlyList<CliCommand> ForTaskQueue(UiOptions options, string ns, string taskQueue)
    {
        ArgumentNullException.ThrowIfNull(options);
        string target = $"--task-queue {Quote(taskQueue)}";
        return
        [
            new("Workflow görevleri", Build(options, ns, "task-queue describe", target)),
            new("Activity görevleri", Build(options, ns, "task-queue describe", target + " --task-queue-type activity")),
        ];
    }

    public static IReadOnlyList<CliCommand> ForSchedule(UiOptions options, string ns, string scheduleId, bool paused = false)
    {
        ArgumentNullException.ThrowIfNull(options);
        string target = $"--schedule-id {Quote(scheduleId)}";
        return
        [
            new("Ayrıntı", Build(options, ns, "schedule describe", target)),
            new("Şimdi çalıştır", Build(options, ns, "schedule trigger", target), "--overlap-policy ile çakışma politikası seçilebilir."),
            paused
                ? new("Devam ettir", Build(options, ns, "schedule toggle", target + " --unpause --reason " + Quote("arayüzden")))
                : new("Duraklat", Build(options, ns, "schedule toggle", target + " --pause --reason " + Quote("arayüzden"))),
            new("Backfill", Build(options, ns, "schedule backfill", target + " --start-time <RFC3339> --end-time <RFC3339>"),
                "Zamanları doldurun (ör. 2026-12-01T00:00:00Z); --overlap-policy isteğe bağlı."),
            new("Sil", Build(options, ns, "schedule delete", target), "Başlattığı workflow'lar silinmez."),
        ];
    }

    /// <summary>Batch işinin ayrıntısı ve (çalışıyorsa) durdurulması.</summary>
    public static IReadOnlyList<CliCommand> ForBatch(UiOptions options, string ns, string jobId, bool running)
    {
        ArgumentNullException.ThrowIfNull(options);
        string target = $"--job-id {Quote(jobId)}";
        var list = new List<CliCommand> { new("Ayrıntı", Build(options, ns, "batch describe", target)), new("Bütün toplu işlemler", Build(options, ns, "batch list", "")) };
        if (running)
        {
            list.Add(new("Durdur", Build(options, ns, "batch terminate", target + " --reason " + Quote("arayüzden")), "Yapılan işlemler geri alınmaz."));
        }
        return list;
    }

    /// <summary>Formdaki toplu işlemin CLI karşılığı (<c>temporal workflow … --query</c>; CLI iş kimliğini kendisi üretir).</summary>
    public static CliCommand ForBatchStart(UiOptions options, string ns, BatchDraft draft)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(draft);
        string common = $"--query {Quote(draft.Query)} --reason {Quote(string.IsNullOrWhiteSpace(draft.Reason) ? "arayüzden" : draft.Reason.Trim())}"
            + (draft.Rate > 0 ? $" --rps {draft.Rate.ToString(CultureInfo.InvariantCulture)}" : "") + " --yes";
        string line = draft.Kind switch
        {
            BatchKind.Terminate => Build(options, ns, "workflow terminate", common),
            BatchKind.Cancel => Build(options, ns, "workflow cancel", common),
            BatchKind.Signal => Build(options, ns, "workflow signal", $"--name {Quote(string.IsNullOrWhiteSpace(draft.SignalName) ? "<signal-adı>" : draft.SignalName.Trim())}"
                + (string.IsNullOrWhiteSpace(draft.SignalInput) ? "" : $" --input {Quote(draft.SignalInput.Trim())}") + " " + common),
            BatchKind.ResetLast => Build(options, ns, "workflow reset", "--type LastWorkflowTask " + draft.Reapply?.CliFlags() + common),
            BatchKind.ResetFirst => Build(options, ns, "workflow reset", "--type FirstWorkflowTask " + draft.Reapply?.CliFlags() + common),
            _ => Build(options, ns, "workflow delete", common),
        };
        return new("Toplu işlem", line, "Sunucuda bir batch işi başlatır; ilerlemesi `temporal batch describe` ile izlenir.");
    }

    /// <summary>Workflow başlatma (<c>temporal workflow start</c>); <paramref name="arguments"/> tırnaklanmış olarak verilir.</summary>
    public static CliCommand ForStart(UiOptions options, string ns, string arguments)
    {
        ArgumentNullException.ThrowIfNull(options);
        return new("Başlat", Build(options, ns, "workflow start", arguments), "Başlatır ve run ID'sini yazar.");
    }

    /// <summary>Tek komut satırı: <paramref name="arguments"/> tırnaklanmış olarak verilir; namespace ve adres eklenir.</summary>
    public static string Line(UiOptions options, string ns, string command, string arguments)
    {
        ArgumentNullException.ThrowIfNull(options);
        return Build(options, ns, command, arguments);
    }

    private static string Build(UiOptions options, string ns, string command, string arguments)
    {
        var line = new StringBuilder("temporal ").Append(command);
        if (arguments.Length > 0)
        {
            line.Append(' ').Append(arguments);
        }
        line.Append(" --namespace ").Append(Quote(ns));
        if (!string.IsNullOrEmpty(options.CliAddress))
        {
            line.Append(" --address ").Append(Quote(options.CliAddress));
        }
        if (options.CliTls)
        {
            line.Append(" --tls");
        }
        return line.ToString();
    }

    /// <summary>
    /// Kopyalanan komutun görünenden farklı olabileceği değer: kontrol karakteri (satır sonu dahil) ya da yön değiştiren Unicode
    /// karakterleri (Trojan Source) içerir.
    /// </summary>
    public static bool Unsafe(string value) => value.Any(c => char.IsControl(c) || c is >= '\u202A' and <= '\u202E' or >= '\u2066' and <= '\u2069' or '\u200E' or '\u200F');

    /// <summary>POSIX kabuğu için: güvenli karakterlerden oluşuyorsa olduğu gibi, değilse tek tırnak içinde (<c>'</c> → <c>'\''</c>).</summary>
    public static string Quote(string value)
    {
        ArgumentNullException.ThrowIfNull(value);
        if (value.Length > 0 && value.All(IsSafe))
        {
            return value;
        }
        return "'" + value.Replace("'", "'\\''", StringComparison.Ordinal) + "'";
    }

    // '=' (zsh'de baştaysa yol açılımı) ve '%' güvenli sayılmaz: tırnaklanır.
    private static bool IsSafe(char c) => char.IsAsciiLetterOrDigit(c) || c is '-' or '_' or '.' or '/' or ':' or '@' or '+' or ',';
}
