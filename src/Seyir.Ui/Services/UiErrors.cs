using Grpc.Core;

namespace Seyir.Ui.Services;

/// <summary>Sunucu hatalarının arayüzde gösterilen metni.</summary>
public static class UiErrors
{
    public static string Of(RpcException e)
    {
        ArgumentNullException.ThrowIfNull(e);
        return e.StatusCode switch
        {
            StatusCode.Unavailable => "Seyir sunucusuna ulaşılamıyor.",
            StatusCode.DeadlineExceeded => "Seyir sunucusu zamanında yanıt vermedi.",
            _ when string.IsNullOrWhiteSpace(e.Status.Detail) => e.StatusCode.ToString(),
            _ => e.Status.Detail,
        };
    }
}
