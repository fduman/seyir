using Seyir.Core.Ports;
using Seyir.Testing;

namespace Seyir.Persistence.Conformance;

/// <summary>Çekirdek testlerinde kullanılan sahte store da gerçekleriyle aynı sözleşmeyi geçmeli.</summary>
public sealed class InMemoryCellLeaseStoreTests : CellLeaseStoreContract
{
    protected override Task<ICellLeaseStore> CreateStoreAsync() => Task.FromResult<ICellLeaseStore>(new InMemoryCellLeaseStore());
}
