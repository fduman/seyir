using Microsoft.Extensions.DependencyInjection;
using Seyir.MemoryStore;
using Seyir.Persistence;
using Seyir.Persistence.Postgres;
using Seyir.Server;

namespace Seyir.MemoryServer;

/// <summary>
/// Bellek içi depoyla Seyir sunucusu; yalnızca tek düğümlü yük testleri içindir. Veriler süreç bitince kaybolur, migration
/// çalışmaz. Depo her cell için (lane deposu her lane için) ayrı kilit kullanır ve yazılarda kayıtları kopyalar: ölçülen kapasite
/// motorun alt sınırıdır.
/// </summary>
public static class Program
{
    public static async Task Main(string[] args)
    {
        // Migration olmadığı için şema sürümü açıkça verilir: PostgreSQL şemasının son sürümü. Küme biçimine bağlı bütün
        // özellikler açık kalır (0 verilseydi kapanırdı).
        int schemaVersion = new MigrationRunner(PostgresSchema.Steps, TimeProvider.System).LatestVersion;
        var stores = StoreRegistration.Create<InMemoryStoreSet, InMemoryStoreSet, InMemoryStoreSet, InMemoryStoreSet, InMemoryLaneStore,
            InMemoryClusterSettingsStore, InMemoryCatalogStore, InMemoryNexusEndpointStore>("memory", schemaVersion, singleNode: true,
            sp => new InMemoryMembershipStore(sp.GetRequiredService<TimeProvider>()));
        var app = await SeyirHost.BuildAsync(args, schemaSteps: null, stores);
        await app.RunAsync();
    }
}
