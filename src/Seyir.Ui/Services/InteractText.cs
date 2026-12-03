using Grpc.Core;

namespace Seyir.Ui.Services;

/// <summary>Query ve Update hatalarının arayüz metni: ne oldu ve ne yapılmalı.</summary>
public static class InteractText
{
    /// <summary>.NET worker'ında yığın izini açan ayar (diğer SDK'larda varsayılan açık).</summary>
    public const string DotnetStackTraceHint =
        ".NET SDK'da yığın izi varsayılan olarak kapalıdır: worker'ı new TemporalWorkerOptions(...) { WorkflowStackTrace = WorkflowStackTrace.Normal } ile başlatın. "
        + "Go, Java, TypeScript ve Python worker'ları yığın izini kendiliğinden verir.";

    public static (string Title, string Detail) Explain(RpcException e, string? queryType = null)
    {
        ArgumentNullException.ThrowIfNull(e);
        string detail = string.IsNullOrWhiteSpace(e.Status.Detail) ? e.StatusCode.ToString() : e.Status.Detail;
        return e.StatusCode switch
        {
            StatusCode.DeadlineExceeded => ("Worker cevap vermedi",
                "Bu workflow'un task queue'sunu dinleyen çalışan bir worker yok ya da istek zamanında işlenmedi. Task queue sayfasında poller'lara bakın."),
            StatusCode.Unavailable => ("Geçici olarak iletilemedi", $"{detail} Birkaç saniye sonra yeniden deneyin."),
            StatusCode.NotFound => ("Workflow bulunamadı", detail),
            StatusCode.InvalidArgument when queryType == SeyirApi.StackTraceQuery => ("Worker yığın izini vermedi", $"{detail}. {DotnetStackTraceHint}"),
            StatusCode.InvalidArgument => (queryType is null ? "Update reddedildi" : "Worker query'yi reddetti", detail),
            StatusCode.FailedPrecondition => ("Şu an yapılamaz", detail),
            StatusCode.ResourceExhausted => ("Sınıra takıldı", $"{detail} Biraz sonra yeniden deneyin."),
            _ => (e.StatusCode.ToString(), detail),
        };
    }
}
