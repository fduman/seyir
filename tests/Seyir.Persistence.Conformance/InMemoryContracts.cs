using Microsoft.Extensions.Time.Testing;
using Seyir.Core.Ports;
using Seyir.MemoryStore;
using Seyir.Testing;

namespace Seyir.Persistence.Conformance;

/// <summary>Çekirdek testlerinde kullanılan sahte store da gerçekleriyle aynı sözleşmeyi geçmeli.</summary>
public sealed class InMemoryCellLeaseStoreTests : CellLeaseStoreContract
{
    protected override Task<ICellLeaseStore> CreateStoreAsync() => Task.FromResult<ICellLeaseStore>(new InMemoryCellLeaseStore());
}

public sealed class InMemoryMembershipStoreTests : MembershipStoreContract
{
    private readonly FakeTimeProvider _time = new();

    protected override Task<IMembershipStore> CreateStoreAsync() => Task.FromResult<IMembershipStore>(new InMemoryMembershipStore(_time));

    protected override Task AdvanceAsync(TimeSpan by)
    {
        _time.Advance(by);
        return Task.CompletedTask;
    }
}

public sealed class InMemoryClusterSettingsStoreTests : ClusterSettingsStoreContract
{
    protected override Task<IClusterSettingsStore> CreateStoreAsync() => Task.FromResult<IClusterSettingsStore>(new InMemoryClusterSettingsStore());
}

public sealed class InMemoryStoreSetTests : StoreSetContract
{
    protected override Task<StoreSet> CreateStoresAsync()
    {
        var stores = new InMemoryStoreSet();
        return Task.FromResult(new StoreSet(stores, stores, stores, stores));
    }
}

public sealed class InMemoryStoreSetCellLeaseTests : CellLeaseStoreContract
{
    protected override Task<ICellLeaseStore> CreateStoreAsync() => Task.FromResult<ICellLeaseStore>(new InMemoryStoreSet());
}

public sealed class InMemoryLaneStoreTests : LaneStoreContract
{
    protected override Task<ILaneStore> CreateStoreAsync() => Task.FromResult<ILaneStore>(new InMemoryLaneStore());
}

public sealed class InMemoryCatalogStoreTests : CatalogStoreContract
{
    protected override Task<ICatalogStore> CreateStoreAsync() => Task.FromResult<ICatalogStore>(new InMemoryCatalogStore());
}

public sealed class InMemoryNexusEndpointStoreTests : NexusEndpointStoreContract
{
    protected override Task<INexusEndpointStore> CreateStoreAsync() => Task.FromResult<INexusEndpointStore>(new InMemoryNexusEndpointStore());
}
