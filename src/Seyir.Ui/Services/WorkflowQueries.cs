using Temporalio.Api.Enums.V1;

namespace Seyir.Ui.Services;

/// <summary>Arayüzün görünürlük sorgularını kuran yardımcılar (Temporal sorgu dili).</summary>
public static class WorkflowQueries
{
    /// <summary>Filtrede gösterilen durumlar, Temporal'ın sorgudaki adlarıyla.</summary>
    public static readonly IReadOnlyList<WorkflowExecutionStatus> Statuses =
    [
        WorkflowExecutionStatus.Running,
        WorkflowExecutionStatus.Completed,
        WorkflowExecutionStatus.Failed,
        WorkflowExecutionStatus.Canceled,
        WorkflowExecutionStatus.Terminated,
        WorkflowExecutionStatus.ContinuedAsNew,
        WorkflowExecutionStatus.TimedOut,
        WorkflowExecutionStatus.Paused,
    ];

    /// <summary>Durumun sorgudaki adı (ör. <c>Running</c>, <c>ContinuedAsNew</c>).</summary>
    public static string NameOf(WorkflowExecutionStatus status) => status switch
    {
        WorkflowExecutionStatus.Running => "Running",
        WorkflowExecutionStatus.Completed => "Completed",
        WorkflowExecutionStatus.Failed => "Failed",
        WorkflowExecutionStatus.Canceled => "Canceled",
        WorkflowExecutionStatus.Terminated => "Terminated",
        WorkflowExecutionStatus.ContinuedAsNew => "ContinuedAsNew",
        WorkflowExecutionStatus.TimedOut => "TimedOut",
        WorkflowExecutionStatus.Paused => "Paused",
        _ => "Unspecified",
    };

    /// <summary>Sorgudaki addan durum (bağlantıdaki filtre); tanınmazsa null.</summary>
    public static WorkflowExecutionStatus? Parse(string? name) =>
        Statuses.Cast<WorkflowExecutionStatus?>().FirstOrDefault(s => NameOf(s!.Value) == name);

    /// <summary>
    /// Kullanıcının sorgusunu durum filtresiyle birleştirir: <c>(sorgu) AND ExecutionStatus = 'Running'</c>. Sorgu boşsa yalnızca
    /// filtre; filtre yoksa sorgu olduğu gibi. Sorgu kullanıcının kendi yetkisiyle sunucuda çalışır (Seyir ORDER BY'ı reddeder).
    /// </summary>
    public static string Combine(string? query, WorkflowExecutionStatus? status)
    {
        string user = query?.Trim() ?? "";
        if (status is not { } s)
        {
            return user;
        }
        string filter = $"ExecutionStatus = '{NameOf(s)}'";
        return user.Length == 0 ? filter : $"({user}) AND {filter}";
    }
}
