#:project ../../../src/Seyir.Protocol/Seyir.Protocol.csproj
#:package Grpc.Net.Client
// Küme analizini (AnalyzeCluster) her 5 sn'de bir okur: son örneğin önemli değerleri ve bulgu kodları; sonunda görülen bulgular.
// Kullanım: dotnet run eng/load/diagnose/watch.cs -- localhost:7333 [saniye]
using System.Globalization;
using Seyir.Protocol.Admin;

string addr = args.Length > 0 ? args[0] : "localhost:7333";
int seconds = args.Length > 1 ? int.Parse(args[1], CultureInfo.InvariantCulture) : 60;
using var channel = Grpc.Net.Client.GrpcChannel.ForAddress($"http://{addr}");
var admin = new AdminService.AdminServiceClient(channel);
var seen = new SortedDictionary<string, (FindingSeverity Severity, string Text)>(StringComparer.Ordinal); // kod başına en ağır hali
var end = DateTime.UtcNow.AddSeconds(seconds);
while (DateTime.UtcNow < end)
{
    try
    {
        var a = await admin.AnalyzeClusterAsync(new AnalyzeClusterRequest { MaxSamples = 1 }, deadline: DateTime.UtcNow.AddSeconds(10));
        var s = a.Nodes.FirstOrDefault()?.Samples.LastOrDefault();
        string codes = string.Join(",", a.Findings.Select(f => $"{f.Code}:{f.Severity.ToString()[0]}"));
        foreach (var f in a.Findings)
        {
            if (!seen.TryGetValue(f.Code, out var known) || f.Severity >= known.Severity)
            {
                seen[f.Code] = (f.Severity, $"{f.Code} ({f.Severity}) — {f.Title}: {f.Detail}");
            }
        }
        Console.WriteLine(string.Create(CultureInfo.InvariantCulture,
            $"{DateTime.Now:HH:mm:ss} cpu={s?.CpuPercent:0} tp={s?.ThreadPoolDelayMs:0}ms rpc95={(s?.HasRpcP95Ms == true ? s.RpcP95Ms : -1):0} store95={(s?.HasStoreP95Ms == true ? s.StoreP95Ms : -1):0} " +
            $"db={(s?.HasDbConnectionsUsed == true ? s.DbConnectionsUsed : -1):0}/{(s?.HasDbConnectionsMax == true ? s.DbConnectionsMax : -1):0} pend={(s?.HasDbPendingRequests == true ? s.DbPendingRequests : -1):0} " +
            $"behind={s?.QueueBehindMs:0}ms({s?.QueueBehindKind}) wwait={s?.WriteWaitAvgMs:0.0} sqlite={(s?.HasSqliteWriteWaitAvgMs == true ? s.SqliteWriteWaitAvgMs : -1):0.0} " +
            $"cache={s?.FlowCacheHits}/{s?.FlowCacheMisses}/{s?.FlowCacheEvictions} | {codes}"));
    }
    catch (Exception e)
    {
        Console.WriteLine($"{DateTime.Now:HH:mm:ss} hata: {e.Message}");
    }
    await Task.Delay(5000);
}
Console.WriteLine("--- görülen bulgular");
foreach (var (_, f) in seen) Console.WriteLine(f.Text);
