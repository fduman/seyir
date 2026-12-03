using Grpc.Core;

namespace Seyir.Ui.Services;

/// <summary>Schedule işlemlerinin hata açıklaması.</summary>
public static class ScheduleOpText
{
    public static (string Title, string Detail) Explain(RpcException e)
    {
        ArgumentNullException.ThrowIfNull(e);
        return e.StatusCode switch
        {
            StatusCode.NotFound => ("Schedule bulunamadı", "Silinmiş olabilir; listeyi yenileyin."),
            StatusCode.InvalidArgument => ("Sunucu isteği reddetti", e.Status.Detail),
            StatusCode.FailedPrecondition => ("Schedule değişmiş", "Arada başka biri değiştirdi; sayfayı yenileyip yeniden deneyin."),
            _ => ("İşlem yapılamadı", UiErrors.Of(e)),
        };
    }
}
