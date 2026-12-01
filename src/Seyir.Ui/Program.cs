using Grpc.Net.Client;
using MudBlazor.Services;
using Seyir.Ui.Components;
using Seyir.Ui.Services;
using Temporalio.Api.OperatorService.V1;
using Temporalio.Api.WorkflowService.V1;

// Seyir arayüzü: Seyir sunucusuna (Temporal gRPC API, varsayılan localhost:7233) bağlanan ayrı Blazor uygulaması.
var builder = WebApplication.CreateBuilder(args);
string endpoint = builder.Configuration["Seyir:Ui:Endpoint"] ?? "http://localhost:7233";
// Büyük geçmiş sayfaları ve payload'lar (Temporal'ın payload sınırı 2 MB) varsayılan 4 MB'a sığmayabilir.
builder.Services.AddSingleton(_ => GrpcChannel.ForAddress(endpoint, new GrpcChannelOptions { MaxReceiveMessageSize = 64 * 1024 * 1024 }));
builder.Services.AddSingleton(sp => new WorkflowService.WorkflowServiceClient(sp.GetRequiredService<GrpcChannel>()));
builder.Services.AddSingleton(sp => new OperatorService.OperatorServiceClient(sp.GetRequiredService<GrpcChannel>()));
builder.Services.AddSingleton(sp => new SeyirApi(
    sp.GetRequiredService<WorkflowService.WorkflowServiceClient>(), sp.GetRequiredService<OperatorService.OperatorServiceClient>()));
// Kimlik doğrulama yok: workflow işlemleri varsayılan olarak kapalı (Seyir:Ui:ReadOnly=false açar).
builder.Services.AddSingleton(UiOptions.From(builder.Configuration["Seyir:Ui:ReadOnly"]));
builder.Services.AddMudServices();
builder.Services.AddRazorComponents().AddInteractiveServerComponents();

var app = builder.Build();
if (!app.Environment.IsDevelopment())
{
    app.UseExceptionHandler("/error", createScopeForErrors: true);
}
app.UseAntiforgery();
app.MapStaticAssets();
app.MapRazorComponents<App>().AddInteractiveServerRenderMode();
await app.RunAsync();
