using System.Globalization;
using Google.Protobuf.WellKnownTypes;
using Temporalio.Api.Activity.V1;
using Temporalio.Api.Common.V1;
using Temporalio.Api.TaskQueue.V1;

namespace Seyir.Ui.Services;

/// <summary>Bekleyen activity'nin değiştirilebilen ayarları, formda yazıldığı gibi (boş: sınırsız ya da sunucu varsayılanı).</summary>
public sealed record ActivityOptionsDraft
{
    public string TaskQueue { get; set; } = "";
    public string StartToClose { get; set; } = "";
    public string ScheduleToClose { get; set; } = "";
    public string ScheduleToStart { get; set; } = "";
    public string Heartbeat { get; set; } = "";
    public string InitialInterval { get; set; } = "";
    public string Backoff { get; set; } = "";
    public string MaximumInterval { get; set; } = "";
    public string MaximumAttempts { get; set; } = "";

    public static ActivityOptionsDraft Of(ActivityOptions? options) => new()
    {
        TaskQueue = options?.TaskQueue?.Name ?? "",
        StartToClose = Text(options?.StartToCloseTimeout),
        ScheduleToClose = Text(options?.ScheduleToCloseTimeout),
        ScheduleToStart = Text(options?.ScheduleToStartTimeout),
        Heartbeat = Text(options?.HeartbeatTimeout),
        InitialInterval = Text(options?.RetryPolicy?.InitialInterval),
        Backoff = options?.RetryPolicy is { BackoffCoefficient: > 0 } b ? b.BackoffCoefficient.ToString(CultureInfo.InvariantCulture) : "",
        MaximumInterval = Text(options?.RetryPolicy?.MaximumInterval),
        MaximumAttempts = options?.RetryPolicy is { MaximumAttempts: > 0 } m ? m.MaximumAttempts.ToString(CultureInfo.InvariantCulture) : "",
    };

    /// <summary>
    /// <paramref name="original"/>'a göre değişen alanlar ve maskesi: dokunulmayan alan gönderilmez, aradaki başka değişiklik
    /// geri alınmaz. Geçersiz değer <see cref="FormatException"/>.
    /// </summary>
    public (ActivityOptions Options, FieldMask Mask) Changes(ActivityOptionsDraft original)
    {
        ArgumentNullException.ThrowIfNull(original);
        var options = new ActivityOptions { RetryPolicy = new RetryPolicy() };
        var mask = new FieldMask();
        if (Changed(TaskQueue, original.TaskQueue, "task_queue.name", mask))
        {
            options.TaskQueue = string.IsNullOrWhiteSpace(TaskQueue)
                ? throw new FormatException("Task queue boş olamaz.")
                : new TaskQueue { Name = TaskQueue.Trim() };
        }
        if (Changed(StartToClose, original.StartToClose, "start_to_close_timeout", mask)) { options.StartToCloseTimeout = Duration(StartToClose); }
        if (Changed(ScheduleToClose, original.ScheduleToClose, "schedule_to_close_timeout", mask)) { options.ScheduleToCloseTimeout = Duration(ScheduleToClose); }
        if (Changed(ScheduleToStart, original.ScheduleToStart, "schedule_to_start_timeout", mask)) { options.ScheduleToStartTimeout = Duration(ScheduleToStart); }
        if (Changed(Heartbeat, original.Heartbeat, "heartbeat_timeout", mask)) { options.HeartbeatTimeout = Duration(Heartbeat); }
        if (Changed(InitialInterval, original.InitialInterval, "retry_policy.initial_interval", mask)) { options.RetryPolicy.InitialInterval = Duration(InitialInterval); }
        if (Changed(Backoff, original.Backoff, "retry_policy.backoff_coefficient", mask)) { options.RetryPolicy.BackoffCoefficient = Coefficient(Backoff); }
        if (Changed(MaximumInterval, original.MaximumInterval, "retry_policy.maximum_interval", mask)) { options.RetryPolicy.MaximumInterval = Duration(MaximumInterval); }
        if (Changed(MaximumAttempts, original.MaximumAttempts, "retry_policy.maximum_attempts", mask)) { options.RetryPolicy.MaximumAttempts = Attempts(MaximumAttempts); }
        return (options, mask);
    }

    /// <summary>Yeni activity'nin yeniden deneme politikası; hiçbir alanı yazılmamışsa null (sunucu varsayılanı).</summary>
    public RetryPolicy? ToRetryPolicy()
    {
        var policy = new RetryPolicy
        {
            InitialInterval = Duration(InitialInterval),
            BackoffCoefficient = Coefficient(Backoff),
            MaximumInterval = Duration(MaximumInterval),
            MaximumAttempts = Attempts(MaximumAttempts),
        };
        return policy.Equals(new RetryPolicy()) ? null : policy;
    }

    internal static Duration? Duration(string text) => StartForm.ToDuration(StartForm.ParseDuration(text));

    private static bool Changed(string value, string original, string path, FieldMask mask)
    {
        if (value.Trim() == original)
        {
            return false;
        }
        mask.Paths.Add(path);
        return true;
    }

    private static double Coefficient(string text) => string.IsNullOrWhiteSpace(text) ? 0
        : double.TryParse(text.Trim().Replace(',', '.'), NumberStyles.AllowDecimalPoint, CultureInfo.InvariantCulture, out double value) && value >= 1 ? value
        : throw new FormatException("Katsayı 1 ya da daha büyük bir sayı olmalı.");

    private static int Attempts(string text) => string.IsNullOrWhiteSpace(text) ? 0
        : int.TryParse(text.Trim(), NumberStyles.None, CultureInfo.InvariantCulture, out int value) ? value
        : throw new FormatException("En çok deneme bir tam sayı olmalı (boş ya da 0: sınırsız).");

    private static string Text(Duration? duration) => StartForm.FormatDuration(duration?.ToTimeSpan());
}
