using Microsoft.Extensions.Time.Testing;
using Seyir.Core.Flows;
using Seyir.Core.Nexus;
using Seyir.Core.Ports;
using Seyir.Protocol.Persistence;

namespace Seyir.Core.Tests.Nexus;

/// <summary>Endpoint önbelleği: ne zaman depoya gider, değişiklik ve depo hatası nasıl görünür.</summary>
public sealed class NexusEndpointRegistryTests
{
    private sealed class Store : INexusEndpointStore
    {
        private readonly List<NexusEndpointRow> _rows = [];
        private long _version;

        public int VersionReads;
        public int Lists;
        public bool Down;
        public TaskCompletionSource? Gate;

        /// <summary>Başka bir düğümün yazısı.</summary>
        public void Put(string name)
        {
            _rows.Add(new NexusEndpointRow(Guid.CreateVersion7(), name, 1, FlowCodec.Encode(new NexusEndpointData())));
            _version++;
        }

        public ValueTask<long> GetVersionAsync(CancellationToken ct)
        {
            VersionReads++;
            return Down ? throw new InvalidOperationException("down") : ValueTask.FromResult(_version);
        }

        public async ValueTask<NexusEndpointTable> ListAsync(CancellationToken ct)
        {
            Lists++;
            if (Down)
            {
                throw new InvalidOperationException("down");
            }
            var table = new NexusEndpointTable(_version, [.. _rows]);
            if (Gate is { } gate)
            {
                await gate.Task;
            }
            return table;
        }

        public ValueTask<NexusEndpointWrite> CreateAsync(Guid id, string name, Blob data, CancellationToken ct)
        {
            _rows.Add(new NexusEndpointRow(id, name, 1, data));
            _version++;
            return ValueTask.FromResult(new NexusEndpointWrite(NexusEndpointWriteOutcome.Saved, 1));
        }

        public ValueTask<NexusEndpointWrite> UpdateAsync(Guid id, long expectedVersion, string name, Blob data, CancellationToken ct) => throw new NotSupportedException();

        public ValueTask<bool> DeleteAsync(Guid id, CancellationToken ct) => throw new NotSupportedException();
    }

    private readonly Store _store = new();
    private readonly FakeTimeProvider _time = new();

    private NexusEndpointRegistry Registry() => new(_store, _time);

    [Fact]
    public async Task A_fresh_list_is_used_without_the_store_and_an_old_one_only_checks_the_version()
    {
        _store.Put("orders");
        var registry = Registry();
        Assert.Equal((0, 0), (_store.Lists, _store.VersionReads)); // kullanılmadan okunmaz
        Assert.NotNull(await registry.FindAsync("orders", Ct));
        Assert.NotNull(await registry.FindAsync("orders", Ct));
        Assert.Equal((1, 0), (_store.Lists, _store.VersionReads));

        _time.Advance(NexusEndpointRegistry.RefreshInterval);
        Assert.NotNull(await registry.FindAsync("orders", Ct));
        Assert.Equal((1, 1), (_store.Lists, _store.VersionReads));

        registry.Invalidate();
        _store.Put("billing");
        Assert.NotNull(await registry.FindAsync("billing", Ct));
        Assert.Equal((2, 2), (_store.Lists, _store.VersionReads));
    }

    [Fact]
    public async Task An_unknown_name_rereads_the_store_at_most_once_per_interval()
    {
        var registry = Registry();
        Assert.Null(await registry.FindAsync("orders", Ct)); // ilk okuma ve bir yeniden okuma
        Assert.Equal((1, 1), (_store.Lists, _store.VersionReads));
        _store.Put("orders"); // bildirim gelmedi
        Assert.Null(await registry.FindAsync("orders", Ct));
        Assert.Equal((1, 1), (_store.Lists, _store.VersionReads));
        _time.Advance(NexusEndpointRegistry.MissRefreshInterval);
        Assert.NotNull(await registry.FindAsync("orders", Ct));
    }

    [Fact]
    public async Task A_verified_miss_reads_the_store_every_time_and_fails_while_it_is_down()
    {
        var registry = Registry();
        Assert.Null(await registry.FindVerifiedAsync(Guid.NewGuid(), "orders", Ct));
        _store.Put("orders"); // bildirim gelmedi, yeniden okuma aralığı dolmadı
        Assert.NotNull(await registry.FindVerifiedAsync(Guid.NewGuid(), "orders", Ct));
        _store.Down = true;
        Assert.NotNull(await registry.FindVerifiedAsync(Guid.NewGuid(), "orders", Ct)); // bilinen, depo gerektirmez
        await Assert.ThrowsAsync<RelayUnavailableException>(async () => await registry.FindVerifiedAsync(Guid.NewGuid(), "stock", Ct));
    }

    [Fact]
    public async Task The_last_list_is_used_while_the_store_is_down_but_admin_reads_fail()
    {
        _store.Down = true;
        var registry = Registry();
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await registry.FindAsync("orders", Ct)); // hiç okunmadı
        _store.Down = false;
        _store.Put("orders");
        Assert.NotNull(await registry.FindAsync("orders", Ct));

        _store.Down = true;
        _time.Advance(NexusEndpointRegistry.RefreshInterval);
        Assert.NotNull(await registry.FindAsync("orders", Ct));
        int reads = _store.VersionReads;
        Assert.NotNull(await registry.FindAsync("orders", Ct)); // art arda denenmez
        Assert.Equal(reads, _store.VersionReads);
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await registry.ListAsync(Ct));
    }

    [Fact]
    public async Task A_read_started_before_a_change_does_not_hide_it()
    {
        _store.Gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var registry = Registry();
        var early = registry.ListAsync(Ct).AsTask();
        while (Volatile.Read(ref _store.Lists) == 0)
        {
            await Task.Delay(5, Ct);
        }
        var gate = _store.Gate;
        _store.Gate = null;
        var created = await registry.CreateAsync("orders", new NexusEndpointData(), Ct);
        Assert.NotNull(created);
        Assert.Equal(created.Id, (await registry.FindAsync("orders", Ct))!.Id);
        gate.SetResult();
        Assert.Empty(await early);
        Assert.NotNull(await registry.FindAsync("orders", Ct)); // geç biten eski okuma yenisini ezmedi
    }
}
