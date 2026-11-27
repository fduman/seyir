// Faz 5'te Blazor bileşenleri (flow geçmişi, takılı işler, lane sağlığı, darboğaz dashboard'ları) buraya gelir.
var builder = WebApplication.CreateBuilder(args);
builder.Services.AddRazorComponents().AddInteractiveServerComponents();
var app = builder.Build();
app.MapGet("/", () => "Seyir UI - Faz 5");
await app.RunAsync().ConfigureAwait(false);
