using System.Net;
using Microsoft.Extensions.DependencyInjection;
using Seyir.Features.Node;
using Seyir.Server;
using Temporalio.Client;

namespace Seyir.Sdk.Tests;

/// <summary>Kaos testinin kaydırılabilir duvar saati (Seyir:Chaos:Enabled) ve uç noktası.</summary>
public sealed class ChaosClockTests
{
    [Fact]
    public async Task Shifted_clock_moves_workflow_times_and_can_be_reset()
    {
        await using var server = await TestServer.StartAsync(TestServer.NewDatabasePath(), TestServer.FreePort(), deleteOnDispose: true,
            "--Seyir:Chaos:Enabled=true");
        var clock = Assert.IsType<ChaosTimeProvider>(server.Services.GetRequiredService<TimeProvider>());
        Assert.Same(clock, server.Services.GetRequiredService<SeyirNodeOptions>().Time);
        using var http = Http2Client(server);

        Assert.Equal("offsetMs=3600000\n", await SendAsync(http, HttpMethod.Post, "/seyir/chaos/clock?offsetMs=3600000", HttpStatusCode.OK));
        Assert.Equal(TimeSpan.FromHours(1), clock.Offset);
        Assert.Equal("offsetMs=3600000\n", await SendAsync(http, HttpMethod.Get, "/seyir/chaos/clock", HttpStatusCode.OK));

        var client = await server.ConnectAsync();
        var handle = await client.StartWorkflowAsync("NoWorker", [], new WorkflowOptions($"chaos-{Guid.NewGuid():N}", "chaos-queue"));
        var shifted = (await handle.DescribeAsync()).StartTime;
        Assert.InRange(shifted - DateTime.UtcNow, TimeSpan.FromMinutes(59), TimeSpan.FromMinutes(61));

        // Geçersiz değer reddedilir, kayma değişmez; sıfır geri alır.
        await SendAsync(http, HttpMethod.Post, "/seyir/chaos/clock?offsetMs=abc", HttpStatusCode.BadRequest);
        await SendAsync(http, HttpMethod.Post, $"/seyir/chaos/clock?offsetMs={(long)TimeSpan.FromDays(2).TotalMilliseconds}", HttpStatusCode.BadRequest);
        Assert.Equal(TimeSpan.FromHours(1), clock.Offset);
        await SendAsync(http, HttpMethod.Post, "/seyir/chaos/clock?offsetMs=0", HttpStatusCode.OK);
        var again = await client.StartWorkflowAsync("NoWorker", [], new WorkflowOptions($"chaos-{Guid.NewGuid():N}", "chaos-queue"));
        Assert.InRange((await again.DescribeAsync()).StartTime - DateTime.UtcNow, TimeSpan.FromMinutes(-1), TimeSpan.FromMinutes(1));
    }

    [Fact]
    public async Task Clock_is_the_system_clock_and_the_endpoint_is_absent_unless_chaos_is_enabled()
    {
        await using var server = await TestServer.StartAsync();
        Assert.Same(TimeProvider.System, server.Services.GetRequiredService<TimeProvider>());
        using var http = Http2Client(server);
        await SendAsync(http, HttpMethod.Post, "/seyir/chaos/clock?offsetMs=1000", HttpStatusCode.NotFound);
    }

    [Fact]
    public void Only_the_wall_clock_shifts()
    {
        var clock = new ChaosTimeProvider { Offset = TimeSpan.FromMinutes(-30) };
        long before = TimeProvider.System.GetTimestamp();
        long timestamp = clock.GetTimestamp();
        Assert.InRange(timestamp - before, 0, TimeProvider.System.TimestampFrequency); // monoton saat kaymaz
        Assert.InRange(TimeProvider.System.GetUtcNow() - clock.GetUtcNow(), TimeSpan.FromMinutes(29), TimeSpan.FromMinutes(31));
        Assert.Throws<ArgumentOutOfRangeException>(() => clock.Offset = TimeSpan.FromDays(2));
    }

    private static HttpClient Http2Client(TestServer server) => new() { BaseAddress = new Uri($"http://localhost:{server.Port}") };

    private static async Task<string> SendAsync(HttpClient http, HttpMethod method, string path, HttpStatusCode expected)
    {
        // Elle kurulan istek DefaultRequestVersion'ı almaz: sunucu yalnızca HTTP/2 (h2c) konuşur.
        using var request = new HttpRequestMessage(method, path);
        request.Version = HttpVersion.Version20;
        request.VersionPolicy = HttpVersionPolicy.RequestVersionExact;
        using var response = await http.SendAsync(request, Ct);
        Assert.Equal(expected, response.StatusCode);
        return await response.Content.ReadAsStringAsync(Ct);
    }
}
