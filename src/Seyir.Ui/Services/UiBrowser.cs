using Microsoft.JSInterop;

namespace Seyir.Ui.Services;

/// <summary>Tarayıcıdan okunan açılış ayarları (<c>wwwroot/seyir.js</c> <c>init</c>).</summary>
public sealed record BrowserSettings(string TimeZone, string Theme, string Clock, bool Dark);

/// <summary>
/// Arayüzün tarayıcı tarafı (<c>wwwroot/seyir.js</c>): saat dilimi, tema ve panoya kopyalama. Devre başına bir örnek; modül ilk
/// çağrıda yüklenir. Devre koptuysa çağrılar sessizce başarısız sayılır (tercihler yalnızca görünüşü etkiler).
/// </summary>
public sealed class UiBrowser(IJSRuntime js) : IAsyncDisposable
{
    private Task<IJSObjectReference>? _module;

    /// <summary>Modül; yükleme başarısız olursa sonraki çağrı yeniden dener.</summary>
    private Task<IJSObjectReference> Module => LoadModuleAsync();

    private async Task<IJSObjectReference> LoadModuleAsync()
    {
        try
        {
            return await (_module ??= js.InvokeAsync<IJSObjectReference>("import", "./seyir.js").AsTask());
        }
        catch (Exception)
        {
            _module = null;
            throw;
        }
    }

    public async Task<BrowserSettings?> InitAsync()
    {
        try
        {
            return await (await Module).InvokeAsync<BrowserSettings>("init");
        }
        catch (Exception e) when (e is JSException or JSDisconnectedException or TaskCanceledException)
        {
            return null;
        }
    }

    /// <summary>Tema ("system", "light", "dark"); sonuç koyu mu.</summary>
    public async Task<bool?> SetThemeAsync(string theme)
    {
        try
        {
            return await (await Module).InvokeAsync<bool>("setTheme", theme);
        }
        catch (Exception e) when (e is JSException or JSDisconnectedException or TaskCanceledException)
        {
            return null;
        }
    }

    public async Task SetClockAsync(bool local)
    {
        try
        {
            await (await Module).InvokeVoidAsync("setClock", local ? "local" : "utc");
        }
        catch (Exception e) when (e is JSException or JSDisconnectedException or TaskCanceledException)
        {
        }
    }

    public async Task<bool> CopyAsync(string text)
    {
        try
        {
            return await (await Module).InvokeAsync<bool>("copy", text);
        }
        catch (Exception e) when (e is JSException or JSDisconnectedException or TaskCanceledException)
        {
            return false;
        }
    }

    /// <summary>Komut paletinin kısayolunu (Ctrl+K / ⌘K) bağlar; tarayıcı <c>Open</c>'ı çağırır.</summary>
    public async Task RegisterPaletteAsync<T>(DotNetObjectReference<T> palette) where T : class
    {
        try
        {
            await (await Module).InvokeVoidAsync("registerPalette", palette);
        }
        catch (Exception e) when (e is JSException or JSDisconnectedException or TaskCanceledException)
        {
        }
    }

    /// <summary>Son açılan workflow'lar (bu tarayıcıda saklanır).</summary>
    public async Task<IReadOnlyList<RecentWorkflow>> RecentAsync()
    {
        try
        {
            return await (await Module).InvokeAsync<RecentWorkflow[]>("recent");
        }
        catch (Exception e) when (e is JSException or JSDisconnectedException or TaskCanceledException or System.Text.Json.JsonException)
        {
            return [];
        }
    }

    /// <summary>Açılan workflow'u son açılanlara ekler (paletin "Son açılanlar"ı).</summary>
    public async Task RememberAsync(RecentWorkflow opened)
    {
        try
        {
            await (await Module).InvokeVoidAsync("setRecent", Palette.Remember(await RecentAsync(), opened));
        }
        catch (Exception e) when (e is JSException or JSDisconnectedException or TaskCanceledException)
        {
        }
    }

    /// <summary>Metni tarayıcıda dosya olarak indirir.</summary>
    public async Task DownloadAsync(string fileName, string text)
    {
        try
        {
            await (await Module).InvokeVoidAsync("download", fileName, text, "application/json");
        }
        catch (Exception e) when (e is JSException or JSDisconnectedException or TaskCanceledException)
        {
        }
    }

    /// <summary>Kaydırılabilir kutuyu (id) verilen piksel yüksekliğine kaydırır.</summary>
    public async Task ScrollBoxAsync(string id, double top)
    {
        try
        {
            await (await Module).InvokeVoidAsync("scrollBox", id, top);
        }
        catch (Exception e) when (e is JSException or JSDisconnectedException or TaskCanceledException)
        {
        }
    }

    /// <summary>
    /// <c>&lt;dialog&gt;</c> öğesini kalıcı olarak açar ya da kapatır; Esc tarayıcıda engellenir ve <paramref name="owner"/>'ın
    /// <c>Dismiss</c>'ine iletilir (kapatıp kapatmamaya bileşen karar verir).
    /// </summary>
    public async Task DialogAsync<T>(Microsoft.AspNetCore.Components.ElementReference element, bool open, DotNetObjectReference<T>? owner) where T : class
    {
        try
        {
            await (await Module).InvokeVoidAsync("dialog", element, open, owner);
        }
        catch (Exception e) when (e is JSException or JSDisconnectedException or TaskCanceledException)
        {
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_module is { IsCompletedSuccessfully: true })
        {
            try
            {
                await (await _module).DisposeAsync();
            }
            catch (JSDisconnectedException)
            {
            }
        }
    }
}
