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
        _ => "Unspecified",
    };

    /// <summary>
    /// Kullanıcının sorgusunu durum filtresiyle birleştirir: <c>(sorgu) AND ExecutionStatus = 'Running'</c>. Sorgu boşsa yalnızca
    /// filtre; filtre yoksa sorgu olduğu gibi. ORDER BY içeren sorgu parantezlenemez: filtre o zaman eklenmez.
    /// </summary>
    public static string Combine(string? query, WorkflowExecutionStatus? status)
    {
        string user = query?.Trim() ?? "";
        if (status is not { } s || user.Contains("ORDER BY", StringComparison.OrdinalIgnoreCase))
        {
            return user;
        }
        string filter = $"ExecutionStatus = '{NameOf(s)}'";
        return user.Length == 0 ? filter : $"({user}) AND {filter}";
    }
}
