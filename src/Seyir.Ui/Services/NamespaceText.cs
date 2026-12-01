using MudBlazor;
using Temporalio.Api.Enums.V1;

namespace Seyir.Ui.Services;

/// <summary>Namespace durumlarının arayüzdeki adı ve rengi.</summary>
public static class NamespaceText
{
    public static string NameOf(NamespaceState state) => state switch
    {
        NamespaceState.Registered => "Kayıtlı",
        NamespaceState.Deprecated => "Kullanımdan kalktı",
        NamespaceState.Deleted => "Silindi",
        _ => state.ToString(),
    };

    public static Color ColorOf(NamespaceState state) => state switch
    {
        NamespaceState.Registered => Color.Success,
        NamespaceState.Deprecated => Color.Warning,
        NamespaceState.Deleted => Color.Error,
        _ => Color.Default,
    };
}
