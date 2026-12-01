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
}
string endpoint = builder.Configuration["Seyir:Ui:Endpoint"] ?? "http://localhost:7233";
// Büyük geçmiş sayfaları ve payload'lar (Temporal'ın payload sınırı 2 MB) varsayılan 4 MB'a sığmayabilir.
builder.Services.AddSingleton(_ => GrpcChannel.ForAddress(endpoint, new GrpcChannelOptions { MaxReceiveMessageSize = 64 * 1024 * 1024 }));
builder.Services.AddSingleton(sp => new WorkflowService.WorkflowServiceClient(sp.GetRequiredService<GrpcChannel>()));
builder.Services.AddSingleton(sp => new OperatorService.OperatorServiceClient(sp.GetRequiredService<GrpcChannel>()));
builder.Services.AddSingleton(sp => new ClusterApi(new Seyir.Protocol.Admin.AdminService.AdminServiceClient(sp.GetRequiredService<GrpcChannel>())));
// Kimlik doğrulama yok: workflow işlemleri varsayılan olarak kapalı (Seyir:Ui:ReadOnly=false açar).
var ui = UiOptions.From(builder.Configuration["Seyir:Ui:ReadOnly"]);
builder.Services.AddSingleton(ui);
builder.Services.AddSingleton(sp => new SeyirApi(
    sp.GetRequiredService<WorkflowService.WorkflowServiceClient>(), sp.GetRequiredService<OperatorService.OperatorServiceClient>(), options: ui));
builder.Services.AddMudServices();
builder.Services.AddRazorComponents().AddInteractiveServerComponents();

var app = builder.Build();
if (!ui.ReadOnly)
{
    // İşlemler açık ve kimlik doğrulama yok: arayüz yalnızca güvenilen ağa açılmalı; AllowedHosts ile host adı da
    // sınırlanmalı (DNS rebinding ile bir web sayfasının operatörün tarayıcısı üzerinden arayüzü kullanmasına karşı).
    UiLog.ActionsEnabled(app.Logger);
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
}

/// <summary>Arayüzün açılış günlükleri.</summary>
internal static partial class UiLog
{
    [LoggerMessage(EventId = 1, Level = LogLevel.Warning, Message = "Seyir UI workflow actions are enabled (Seyir:Ui:ReadOnly=false) and the UI has no "
        + "authentication. Expose it only on a trusted network and set AllowedHosts.")]
    public static partial void ActionsEnabled(ILogger logger);
}
