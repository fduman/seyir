using System.Collections.Concurrent;
using System.Reflection;
using Seyir.Core;
using Seyir.Core.Flows;
using Seyir.Core.Lanes;
using Seyir.Core.Nexus;
using Seyir.Core.Ports;
using Seyir.Core.Queues;
using Seyir.Features.Node;
using Seyir.Persistence;
using Seyir.Persistence.Sqlite;
using Seyir.Protocol.Node;
using Seyir.Protocol.Persistence;

namespace Seyir.Engine.Tests;

/// <summary>Cell'in kuyruk işleyicilerinden biri durursa cell bırakılıp yeniden alınır: kuyruk sessizce sahipsiz kalmaz.</summary>
public sealed class CellHostTests : IAsyncLifetime, IDispatchSink, IRelayTransport, INexusTransport
{
    private SqliteDatabase _db = null!;

    public async ValueTask InitializeAsync()
    {
        _db = new SqliteDatabase($"Data Source=host-{Guid.NewGuid():N};Mode=Memory;Cache=Shared");
        await using var conn = await _db.OpenAsync(Ct);
        await using var session = new SqliteSchemaSession(conn);
        var runner = new MigrationRunner(SqliteSchema.Steps, TimeProvider.System);
        await runner.MigrateAsync(session, runner.LatestVersion, contractGateOpen: true, Ct);
    }

    public async ValueTask DisposeAsync() => await _db.DisposeAsync();

    ValueTask IDispatchSink.DispatchAsync(DispatchRecord record, CancellationToken ct) => ValueTask.CompletedTask;

    ValueTask<DeliverResponse> IRelayTransport.DeliverAsync(Delivery delivery, CancellationToken ct) => throw new RelayUnavailableException("test");

    ValueTask<NexusEndpoint?> INexusTransport.FindEndpointAsync(string id, string name, CancellationToken ct) => ValueTask.FromResult<NexusEndpoint?>(null);

    ValueTask<NexusOfferResult> INexusTransport.OfferAsync(RealmId realm, string taskQueue, NexusTask task, TimeSpan timeout, CancellationToken ct) =>
        throw new LaneUnavailableException("test");

    /// <summary>Giden kuyruğun ilk okuması başka bir cell'in kaybını bildirir: işleyici bunu kendi kaybı sanıp biter.</summary>
    public class MisleadingQueue : DispatchProxy
    {
        private int _thrown;

        public ICellQueueStore Inner { get; set; } = null!;

        protected override object? Invoke(MethodInfo? targetMethod, object?[]? args) =>
            targetMethod!.Name == nameof(ICellQueueStore.ReadAsync) && args!.Contains(CellQueueKind.Outbound) && Interlocked.Exchange(ref _thrown, 1) == 0
                ? throw new CellLostException(new CellId(7))
                : targetMethod.Invoke(Inner, args);
    }

    private sealed class Events : INodeEvents
    {
        public ConcurrentQueue<string> Log { get; } = new();

        public void CellAcquired(CellId cell, Epoch epoch) => Log.Enqueue("acquired");

        public void CellAcquireFailed(CellId cell, Exception error) => Log.Enqueue(error.Message);

        public void CellLost(CellId cell, Epoch epoch) => Log.Enqueue("lost");

        public void LeaseRenewalFailed(CellId cell, Epoch epoch, Exception? error) => Log.Enqueue("renewal");

        public void QueueProcessorFailed(CellId cell, CellQueueKind kind, int consecutiveFailures, Exception error) => Log.Enqueue("queue");

        public void TaskParked(CellId cell, CellQueueKind kind, QueueKey key, Exception error) => Log.Enqueue("parked");

        public void MembershipChanged(string nodeId, IReadOnlyList<string> members)
        {
        }

        public void MembershipFailed(string nodeId, Exception error)
        {
        }
    }

    [Fact]
    public async Task A_processor_that_ends_while_the_cell_is_owned_makes_the_host_take_the_cell_again()
    {
        var queue = DispatchProxy.Create<ICellQueueStore, MisleadingQueue>();
        // ReSharper disable once SuspiciousTypeConversion.Global // DispatchProxy örneği bu tipten türer
        ((MisleadingQueue)queue).Inner = new SqliteCellQueueStore(_db);
        var events = new Events();
        using var gate = new SemaphoreSlim(1);
        await using var host = new CellHost(new CellId(1), new CellHostServices(new SqliteCellLeaseStore(_db), new SqliteFlowStore(_db),
            new SqliteJournalStore(_db), queue, this, this, events, new FlowEngineOptions(), new QueueProcessorOptions(), _ => true, gate,
            TimeSpan.FromMilliseconds(20), TimeProvider.System, Nexus: this));

        for (int i = 0; i < 1000 && events.Log.Count(e => e == "acquired") < 2; i++)
        {
            await Task.Delay(10, Ct);
        }
        Assert.Equal("acquired", events.Log.First());
        Assert.True(events.Log.Any(e => e.Contains("Outbound", StringComparison.Ordinal)), string.Join(" | ", events.Log));
        Assert.NotNull(await host.EngineAsync(Ct));
    }
}
