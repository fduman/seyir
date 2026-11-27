using Seyir.Server;

var app = await SeyirHost.BuildAsync(args);
await app.RunAsync();
