namespace Seyir.Ui.Services;

/// <summary>
/// Arayüz ayarları. <see cref="ReadOnly"/> (varsayılan açık): workflow işlemleri (terminate, cancel, signal, reset, delete)
/// gösterilmez. Arayüzde kimlik doğrulama yoktur; işlemleri açan kurulum arayüzü yalnızca güvenilen ağa açmalıdır.
/// </summary>
public sealed record UiOptions(bool ReadOnly = true)
{
    /// <summary><c>Seyir:Ui:ReadOnly</c>: yanlış yazılmış değer sessizce "işlemler açık" sayılmasın.</summary>
    public static UiOptions From(string? readOnly) => readOnly is null
        ? new UiOptions()
        : bool.TryParse(readOnly, out bool value) ? new UiOptions(value)
        : throw new InvalidOperationException($"Seyir:Ui:ReadOnly must be true or false, not '{readOnly}'.");
}
