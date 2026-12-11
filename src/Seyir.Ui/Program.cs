using Grpc.Net.Client;
using MudBlazor.Services;
using Seyir.Ui.Components;
using Seyir.Ui.Services;
using Temporalio.Api.OperatorService.V1;
using Temporalio.Api.WorkflowService.V1;

// Seyir arayüzü: Seyir sunucusuna (Temporal gRPC API, varsayılan localhost:7233) bağlanan ayrı Blazor uygulaması.
var builder = WebApplication.CreateBuilder(args);
// Build çıktısından Development dışında çalışırken de framework'ün ve paketlerin statik dosyaları (_framework/blazor.web.js,
// MudBlazor) bulunsun; ASP.NET Core bunu kendiliğinden yalnızca Development'ta yapar. Yayımlanmış uygulamada bildirim
// dosyası yoktur ve çağrının etkisi olmaz.
builder.WebHost.UseStaticWebAssets();
// Varsayılan adres http://localhost:8383 (yalnızca bu makine); --urls, ASPNETCORE_URLS ya da HTTP_PORTS verilirse onlar geçer.
if (string.IsNullOrEmpty(builder.Configuration["urls"]) && string.IsNullOrEmpty(builder.Configuration["http_ports"])
    && string.IsNullOrEmpty(builder.Configuration["https_ports"]))
{
    builder.WebHost.UseUrls(UiDefaults.Url);
    // Yalnızca yerel adlar: DNS rebinding ile bir web sayfası tarayıcı üzerinden arayüzü (ve payload'ları) okuyamasın.
    if (string.IsNullOrEmpty(builder.Configuration["AllowedHosts"]))
    {
        builder.Configuration["AllowedHosts"] = UiDefaults.LocalHosts;
    }
}
string endpoint = builder.Configuration["Seyir:Ui:Endpoint"] ?? "http://localhost:7233";
if (!Uri.TryCreate(endpoint, UriKind.Absolute, out var endpointUri) || endpointUri.Scheme is not ("http" or "https"))
{
    throw new InvalidOperationException($"Seyir:Ui:Endpoint must be an absolute http or https URI, not '{endpoint}'.");
}
// Büyük geçmiş sayfaları ve payload'lar (Temporal'ın payload sınırı 2 MB) varsayılan 4 MB'a sığmayabilir.
builder.Services.AddSingleton(_ => GrpcChannel.ForAddress(endpoint, new GrpcChannelOptions { MaxReceiveMessageSize = 64 * 1024 * 1024 }));
builder.Services.AddSingleton(sp => new WorkflowService.WorkflowServiceClient(sp.GetRequiredService<GrpcChannel>()));
builder.Services.AddSingleton(sp => new OperatorService.OperatorServiceClient(sp.GetRequiredService<GrpcChannel>()));
builder.Services.AddSingleton(sp => new ClusterApi(new Seyir.Protocol.Admin.AdminService.AdminServiceClient(sp.GetRequiredService<GrpcChannel>())));
// Kimlik doğrulama yok: workflow işlemleri varsayılan olarak kapalı (Seyir:Ui:ReadOnly=false açar).
var ui = UiOptions.From(builder.Configuration["Seyir:Ui:ReadOnly"]) with
{
    CliAddress = $"{endpointUri.Host}:{endpointUri.Port.ToString(System.Globalization.CultureInfo.InvariantCulture)}",
    CliTls = endpointUri.Scheme == "https",
};
builder.Services.AddSingleton(ui);
builder.Services.AddSingleton(sp => new RulesApi(new Seyir.Protocol.Admin.AdminService.AdminServiceClient(sp.GetRequiredService<GrpcChannel>()), ui));
builder.Services.AddSingleton(sp => new SeyirApi(
    sp.GetRequiredService<WorkflowService.WorkflowServiceClient>(), sp.GetRequiredService<OperatorService.OperatorServiceClient>(), options: ui));
builder.Services.AddMudServices();
// Devre başına: tarayıcının saat dilimi ve UTC/yerel seçimi, tema ve panoya kopyalama (wwwroot/seyir.js).
builder.Services.AddScoped<UiClock>();
builder.Services.AddScoped<UiBrowser>();
// Büyük bir signal girdisi (varsayılan 32 KB) bağlantıyı açıklamasız koparmasın.
builder.Services.AddRazorComponents().AddInteractiveServerComponents()
    .AddHubOptions(o => o.MaximumReceiveMessageSize = 2 * 1024 * 1024);

var app = builder.Build();
if (!ui.ReadOnly || app.Configuration["AllowedHosts"] is null or "*")
{
    // Kimlik doğrulama yok: işlemler açıksa ya da host adı sınırlanmamışsa (ör. konteynerde HTTP_PORTS) uyarılır; arayüz
    // yalnızca güvenilen ağa açılmalı, AllowedHosts DNS rebinding'e karşı host adını sınırlamalı.
    UiLog.ActionsEnabled(app.Logger, !ui.ReadOnly, app.Configuration["AllowedHosts"] ?? "*");
}
if (!app.Environment.IsDevelopment())
{
    app.UseExceptionHandler("/error", createScopeForErrors: true);
}
app.UseAntiforgery();
app.MapStaticAssets();
app.MapRazorComponents<App>().AddInteractiveServerRenderMode();
await app.RunAsync();

/// <summary>Arayüzün varsayılanları.</summary>
internal static class UiDefaults
{
    public const string Url = "http://localhost:8383";

    public const string LocalHosts = "localhost;127.0.0.1;[::1]";
}

/// <summary>Arayüzün açılış günlükleri.</summary>
internal static partial class UiLog
{
    [LoggerMessage(EventId = 1, Level = LogLevel.Warning, Message = "Seyir UI has no authentication (workflow actions enabled: {ActionsEnabled}, "
        + "AllowedHosts: {AllowedHosts}). Expose it only on a trusted network and restrict AllowedHosts.")]
    public static partial void ActionsEnabled(ILogger logger, bool actionsEnabled, string allowedHosts);
}
