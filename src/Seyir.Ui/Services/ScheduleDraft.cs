using System.Globalization;
using System.Text;
using Google.Protobuf.WellKnownTypes;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.Schedule.V1;
using Temporalio.Api.TaskQueue.V1;
using Temporalio.Api.Workflow.V1;

namespace Seyir.Ui.Services;

/// <summary>
/// Yapılandırılmış takvim → cron metni. Sunucu cron'u yapılandırılmış takvime çevirip öyle saklar (Describe kullanıcının
/// yazdığını değil bunu döner); form takvimi yeniden cron olarak gösterir. Gün ve hafta günü Seyir'de de Temporal'daki gibi
/// birlikte (VE) eşleştiğinden ve cron 7 alanı (saniye, yıl) taşıyabildiğinden çeviri kayıpsızdır.
/// </summary>
public static class ScheduleCron
{
    public static string ToCron(StructuredCalendarSpec calendar)
    {
        ArgumentNullException.ThrowIfNull(calendar);
        string second = Field(calendar.Second, 0, 59, "0");
        string minute = Field(calendar.Minute, 0, 59, "0");
        string hour = Field(calendar.Hour, 0, 23, "0");
        string day = Field(calendar.DayOfMonth, 1, 31, "*");
        string month = Field(calendar.Month, 1, 12, "*");
        string weekday = Field(calendar.DayOfWeek, 0, 6, "*");
        string year = Field(calendar.Year, int.MinValue, int.MaxValue, "*");
        string text = second == "0" && year == "*"
            ? $"{minute} {hour} {day} {month} {weekday}"
            : $"{second} {minute} {hour} {day} {month} {weekday} {year}";
        string comment = calendar.Comment.ReplaceLineEndings(" ").Trim();
        return comment.Length == 0 ? text : $"{text} # {comment}";
    }

    /// <summary>Alanın cron yazımı; boş liste Temporal varsayılanıdır (saniye/dakika/saat 0, diğerleri hepsi).</summary>
    private static string Field(Google.Protobuf.Collections.RepeatedField<Temporalio.Api.Schedule.V1.Range> ranges, int min, int max, string empty)
    {
        if (ranges.Count == 0)
        {
            return empty;
        }
        return string.Join(',', ranges.Select(r =>
        {
            int end = r.End < r.Start ? r.Start : r.End;
            int step = r.Step <= 0 ? 1 : r.Step;
            string body = r.Start == min && end == max ? "*"
                : r.Start == end ? r.Start.ToString(CultureInfo.InvariantCulture)
                : $"{r.Start.ToString(CultureInfo.InvariantCulture)}-{end.ToString(CultureInfo.InvariantCulture)}";
            return step == 1 || r.Start == end ? body : $"{body}/{step.ToString(CultureInfo.InvariantCulture)}";
        }));
    }
}

/// <summary>Aralık satırı: her <see cref="Every"/>'de bir, <see cref="Phase"/> kaydırmasıyla (ör. her 1h, :15'te).</summary>
public sealed class IntervalRow
{
    public string Every { get; set; } = "";

    public string Phase { get; set; } = "";
}

/// <summary>
/// Schedule formunun alanları (metin olarak). Formda olmayan her şey (eylemin memo'su, header'ları, retry politikası, hariç
/// tutulan takvimler…) <see cref="Original"/>'dan korunur: düzenleme yalnızca formdaki alanları değiştirir.
/// </summary>
public sealed class ScheduleDraft
{
    public string ScheduleId { get; set; } = "";
    public List<string> Crons { get; } = [];
    public List<IntervalRow> Intervals { get; } = [];
    public List<StructuredCalendarSpec> Excluded { get; } = [];
    public string TimeZone { get; set; } = "";
    public DateTimeOffset? StartAt { get; set; }
    public DateTimeOffset? EndAt { get; set; }
    public string Jitter { get; set; } = "";

    /// <summary>Başlatılan workflow; <see cref="StartDraft.WorkflowId"/> önektir (sunucu sonuna zamanı ekler).</summary>
    public StartDraft Action { get; set; } = new();

    public ScheduleOverlapPolicy Overlap { get; set; }
    public string CatchupWindow { get; set; } = "";
    public bool PauseOnFailure { get; set; }
    public bool Paused { get; set; }
    public string Notes { get; set; } = "";
    public bool Limited { get; set; }
    public long RemainingActions { get; set; }

    /// <summary>Okunan schedule (düzenleme ve "benzerini oluştur"): formda olmayan alanlar buradan gelir.</summary>
    public Schedule? Original { get; set; }

    public static ScheduleDraft New() => new() { ScheduleId = StartForm.SuggestId("schedule"), Crons = { "" } };

    /// <summary>Okunan schedule'dan form.</summary>
    public static ScheduleDraft From(string scheduleId, Schedule schedule)
    {
        ArgumentNullException.ThrowIfNull(schedule);
        var spec = schedule.Spec ?? new ScheduleSpec();
        var start = schedule.Action?.StartWorkflow;
        var (input, spread, copied) = StartForm.ArgsText(start?.Input);
        var draft = new ScheduleDraft
        {
            ScheduleId = scheduleId,
            TimeZone = spec.TimezoneName,
            StartAt = spec.StartTime?.ToDateTimeOffset(),
            EndAt = spec.EndTime?.ToDateTimeOffset(),
            Jitter = StartForm.FormatDuration(spec.Jitter?.ToTimeSpan()),
            Action = new StartDraft
            {
                WorkflowId = start?.WorkflowId ?? "",
                Type = start?.WorkflowType?.Name ?? "",
                TaskQueue = start?.TaskQueue?.Name ?? "",
                Input = input,
                Spread = spread,
                InputNotCopied = !copied,
                RunTimeout = StartForm.FormatDuration(start?.WorkflowRunTimeout?.ToTimeSpan()),
                ExecutionTimeout = StartForm.FormatDuration(start?.WorkflowExecutionTimeout?.ToTimeSpan()),
                TaskTimeout = StartForm.FormatDuration(start?.WorkflowTaskTimeout?.ToTimeSpan()),
            },
            Overlap = schedule.Policies?.OverlapPolicy ?? ScheduleOverlapPolicy.Unspecified,
            CatchupWindow = StartForm.FormatDuration(schedule.Policies?.CatchupWindow?.ToTimeSpan()),
            PauseOnFailure = schedule.Policies?.PauseOnFailure ?? false,
            Paused = schedule.State?.Paused ?? false,
            Notes = schedule.State?.Notes ?? "",
            Limited = schedule.State?.LimitedActions ?? false,
            RemainingActions = schedule.State?.RemainingActions ?? 0,
            Original = schedule.Clone(),
        };
        draft.Crons.AddRange(spec.StructuredCalendar.Select(ScheduleCron.ToCron));
        draft.Crons.AddRange(spec.CronString);
        draft.Intervals.AddRange(spec.Interval.Select(i => new IntervalRow
        {
            Every = StartForm.FormatDuration(i.Interval?.ToTimeSpan()),
            Phase = StartForm.FormatDuration(i.Phase?.ToTimeSpan()),
        }));
        draft.Excluded.AddRange(spec.ExcludeStructuredCalendar.Select(c => c.Clone()));
        return draft;
    }

    /// <summary>Formun takvimi; geçersiz süre <see cref="FormatException"/> (cron'u sunucu doğrular).</summary>
    public ScheduleSpec ToSpec()
    {
        var spec = new ScheduleSpec { TimezoneName = TimeZone.Trim() };
        spec.CronString.AddRange(Crons.Select(c => c.Trim()).Where(c => c.Length > 0));
        foreach (var row in Intervals.Where(r => !string.IsNullOrWhiteSpace(r.Every) || !string.IsNullOrWhiteSpace(r.Phase)))
        {
            var every = StartForm.ParseDuration(row.Every) ?? throw new FormatException("Aralık satırında \"her\" süresi gerekli.");
            spec.Interval.Add(new IntervalSpec
            {
                Interval = Duration.FromTimeSpan(every),
                Phase = StartForm.ParseDuration(row.Phase) is { } phase ? Duration.FromTimeSpan(phase) : null,
            });
        }
        spec.ExcludeStructuredCalendar.AddRange(Excluded.Select(c => c.Clone()));
        if (StartAt is { } s) { spec.StartTime = Timestamp.FromDateTimeOffset(s); }
        if (EndAt is { } e) { spec.EndTime = Timestamp.FromDateTimeOffset(e); }
        if (StartForm.ParseDuration(Jitter) is { } jitter) { spec.Jitter = Duration.FromTimeSpan(jitter); }
        return spec;
    }

    /// <summary>Kaydedilecek schedule; geçersiz alan <see cref="FormatException"/>, geçersiz girdi JSON'u <see cref="System.Text.Json.JsonException"/>.</summary>
    public Schedule ToSchedule()
    {
        var schedule = Original?.Clone() ?? new Schedule();
        schedule.Spec = ToSpec();
        var start = schedule.Action?.StartWorkflow?.Clone() ?? new NewWorkflowExecutionInfo();
        start.WorkflowId = Action.WorkflowId.Trim();
        start.WorkflowType = new WorkflowType { Name = Action.Type.Trim() };
        start.TaskQueue = new TaskQueue { Name = Action.TaskQueue.Trim(), Kind = TaskQueueKind.Normal };
        // JSON'a çevrilemeyen girdi formda boş görünür: kullanıcı yazmadıysa eskisi korunur.
        if (!(Action.InputNotCopied && string.IsNullOrWhiteSpace(Action.Input)))
        {
            start.Input = SeyirApi.JsonArgs(Action.Input, Action.Spread);
        }
        start.WorkflowRunTimeout = StartForm.ToDuration(StartForm.ParseDuration(Action.RunTimeout));
        start.WorkflowExecutionTimeout = StartForm.ToDuration(StartForm.ParseDuration(Action.ExecutionTimeout));
        start.WorkflowTaskTimeout = StartForm.ToDuration(StartForm.ParseDuration(Action.TaskTimeout));
        schedule.Action = new ScheduleAction { StartWorkflow = start };
        schedule.Policies ??= new SchedulePolicies();
        schedule.Policies.OverlapPolicy = Overlap;
        schedule.Policies.CatchupWindow = StartForm.ToDuration(StartForm.ParseDuration(CatchupWindow));
        schedule.Policies.PauseOnFailure = PauseOnFailure;
        schedule.State = new ScheduleState
        {
            Paused = Paused,
            Notes = Notes.Trim(),
            LimitedActions = Limited,
            RemainingActions = Limited ? RemainingActions : 0,
        };
        return schedule;
    }

    /// <summary>Formun eksik alanları (gönderilmeden).</summary>
    public string? Missing() =>
        string.IsNullOrWhiteSpace(ScheduleId) ? "Schedule ID gerekli."
        : string.IsNullOrWhiteSpace(Action.WorkflowId) || string.IsNullOrWhiteSpace(Action.Type) || string.IsNullOrWhiteSpace(Action.TaskQueue)
            ? "Başlatılan workflow'un ID öneki, tipi ve task queue'su gerekli."
        : Limited && RemainingActions <= 0 ? "Sınırlı çalıştırmada kalan sayı sıfırdan büyük olmalı."
        : null;

    /// <summary>Gönderilen değerlerin özeti: aynıysa yeniden gönderme aynı istek kimliğini taşır.</summary>
    public string Fingerprint() => string.Join('\u001f', ScheduleId, string.Join('\u001e', Crons),
        string.Join('\u001e', Intervals.Select(i => i.Every + "/" + i.Phase)), TimeZone, StartAt, EndAt, Jitter, Action.Fingerprint(),
        Overlap, CatchupWindow, PauseOnFailure, Paused, Notes, Limited, RemainingActions);

    /// <summary>Formun Temporal CLI karşılığı (<c>temporal schedule create</c> ya da <c>update</c>).</summary>
    public CliCommand Cli(UiOptions options, string ns, bool update)
    {
        var args = new StringBuilder("--schedule-id ").Append(CliCommands.Quote(Or(ScheduleId, "<schedule-id>")));
        foreach (string cron in Crons.Where(c => !string.IsNullOrWhiteSpace(c)))
        {
            args.Append(" --cron ").Append(CliCommands.Quote(cron.Trim()));
        }
        foreach (var row in Intervals.Where(r => !string.IsNullOrWhiteSpace(r.Every)))
        {
            string value = row.Every.Trim() + (string.IsNullOrWhiteSpace(row.Phase) ? "" : "/" + row.Phase.Trim());
            args.Append(" --interval ").Append(CliCommands.Quote(value.Replace(" ", "", StringComparison.Ordinal)));
        }
        StartForm.Flag(args, "--time-zone", TimeZone);
        StartForm.Flag(args, "--start-time", StartAt?.ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture) ?? "");
        StartForm.Flag(args, "--end-time", EndAt?.ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture) ?? "");
        StartForm.Flag(args, "--jitter", Jitter);
        args.Append(" --workflow-id ").Append(CliCommands.Quote(Or(Action.WorkflowId, "<workflow-id-öneki>")));
        args.Append(" --type ").Append(CliCommands.Quote(Or(Action.Type, "<tip>")));
        args.Append(" --task-queue ").Append(CliCommands.Quote(Or(Action.TaskQueue, "<task-queue>")));
        foreach (string input in StartForm.CliInputs(Action))
        {
            args.Append(" --input ").Append(CliCommands.Quote(input));
        }
        StartForm.Flag(args, "--run-timeout", Action.RunTimeout);
        StartForm.Flag(args, "--execution-timeout", Action.ExecutionTimeout);
        StartForm.Flag(args, "--task-timeout", Action.TaskTimeout);
        if (Overlap != ScheduleOverlapPolicy.Unspecified)
        {
            args.Append(" --overlap-policy ").Append(OverlapName(Overlap));
        }
        StartForm.Flag(args, "--catchup-window", CatchupWindow);
        if (PauseOnFailure) { args.Append(" --pause-on-failure"); }
        if (Paused) { args.Append(" --paused"); }
        StartForm.Flag(args, "--notes", Notes, raw: true);
        if (Limited) { args.Append(" --remaining-actions ").Append(RemainingActions.ToString(CultureInfo.InvariantCulture)); }
        string hint = (update ? "Tanımın tamamını değiştirir: formdaki her alan verilir." : "Schedule'ı oluşturur.")
            + (Excluded.Count > 0 ? " Hariç tutulan takvimler CLI bayraklarıyla verilemez (komutta yok)." : "");
        return new CliCommand(update ? "Güncelle" : "Oluştur", CliCommands.Line(options, ns, update ? "schedule update" : "schedule create", args.ToString()), hint);
    }

    /// <summary>CLI'nin çakışma politikası adı.</summary>
    public static string OverlapName(ScheduleOverlapPolicy policy) => policy switch
    {
        ScheduleOverlapPolicy.BufferOne => "BufferOne",
        ScheduleOverlapPolicy.BufferAll => "BufferAll",
        ScheduleOverlapPolicy.CancelOther => "CancelOther",
        ScheduleOverlapPolicy.TerminateOther => "TerminateOther",
        ScheduleOverlapPolicy.AllowAll => "AllowAll",
        _ => "Skip",
    };

    private static string Or(string value, string placeholder) => string.IsNullOrWhiteSpace(value) ? placeholder : value.Trim();
}
