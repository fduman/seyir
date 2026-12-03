using System.Globalization;
using System.Text;

namespace Seyir.Ui.Services;

/// <summary>Bir CLI komutu: ne yaptığı ve kopyalanacak satır.</summary>
public sealed record CliCommand(string Label, string Text, string? Hint = null);

/// <summary>
/// Arayüzde görülen şeyin Temporal CLI (<c>temporal</c>) karşılığı: Seyir Temporal API'sini konuştuğu için aynı komutlar
/// çalışır. Komutlar arayüzün bağlandığı adresi (<see cref="UiOptions.CliAddress"/>) ve namespace'i taşır; değerler POSIX
/// kabuğu için tırnaklanır (yalnızca gerekirse, tek tırnakla). Değiştiren komutlar (signal, iptal, sonlandırma, reset) kopyalanır,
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
        };
        if (running)
        {
            list.Add(new("Yığın izi", Build(options, ns, "workflow stack", target), "Worker'dan workflow'un o anki yığın izini ister (worker çalışıyor olmalı)."));
            list.Add(new("Signal gönder", Build(options, ns, "workflow signal", $"--workflow-id {Quote(workflowId)} --name <signal-adı> --input '{{}}'"),
                "<signal-adı> ve girdiyi doldurun."));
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

    public static IReadOnlyList<CliCommand> ForSchedule(UiOptions options, string ns, string scheduleId)
    {
        ArgumentNullException.ThrowIfNull(options);
        string target = $"--schedule-id {Quote(scheduleId)}";
        return
        [
            new("Ayrıntı", Build(options, ns, "schedule describe", target)),
            new("Şimdi çalıştır", Build(options, ns, "schedule trigger", target)),
            new("Duraklat", Build(options, ns, "schedule toggle", target + " --pause --reason " + Quote("arayüzden"))),
        ];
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

    private static bool IsSafe(char c) => char.IsAsciiLetterOrDigit(c) || c is '-' or '_' or '.' or '/' or ':' or '@' or '%' or '+' or '=' or ',';
}
