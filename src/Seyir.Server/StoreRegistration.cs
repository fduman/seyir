using System.Diagnostics.CodeAnalysis;
using Seyir.Core.Ports;

namespace Seyir.Server;

/// <summary>
/// Sunucunun kendi depoları (SQLite, PostgreSQL) dışında dışarıdan verilen bir depo kaydı: yük testi ve test sunucuları
/// içindir (ör. <c>bench/Seyir.MemoryServer</c>). <see cref="SeyirHost.BuildAsync(string[], IReadOnlyList{Seyir.Persistence.ISchemaStep}?, StoreRegistration?)"/>'a
/// verildiğinde <c>Seyir:Store</c> seçimi ve şema migration'ı çalışmaz; store'lar yine ölçüm sarmalayıcılarıyla
/// (<c>Metered*Store</c>) kaydedilir. Üretim sunucusu (<c>Program.cs</c>) bunu hiç vermez.
/// </summary>
public sealed class StoreRegistration
{
    private StoreRegistration(string name, int schemaVersion, bool singleNode, Action<IServiceCollection> register)
    {
        Name = name;
        SchemaVersion = schemaVersion;
        SingleNode = singleNode;
        Register = register;
    }

    /// <summary>Deponun adı (loglar ve hata iletileri).</summary>
    public string Name { get; }

    /// <summary>
    /// Düğümün ilan ettiği şema sürümü ve küme biçimi düzeyi. Migration çalışmadığı için açıkça verilir: 0 verilirse
    /// biçim düzeyine bağlı özellikler kapanır. Bellek deposu PostgreSQL şemasının son sürümünü bildirir.
    /// </summary>
    public int SchemaVersion { get; }

    /// <summary>true: depo süreç içindedir, yalnızca tek düğüm desteklenir (<c>Seyir:Address</c> verilirse açılış durur).</summary>
    public bool SingleNode { get; }

    internal Action<IServiceCollection> Register { get; }

    /// <summary>Somut store tipleriyle kayıt; sunucu onları kendi tipleriyle kaydeder, arayüzleri ölçüm sarmalayıcısıyla verir.</summary>
    public static StoreRegistration Create<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TLease, [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TFlow, [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TJournal,
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TQueue, [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TLane, [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TSettings,
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TCatalog,
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TNexus>(
        string name, int schemaVersion, bool singleNode, Func<IServiceProvider, IMembershipStore> membership)
        where TLease : class, ICellLeaseStore where TFlow : class, IFlowStore where TJournal : class, IJournalStore
        where TQueue : class, ICellQueueStore where TLane : class, ILaneStore where TSettings : class, IClusterSettingsStore where TCatalog : class, ICatalogStore
        where TNexus : class, INexusEndpointStore
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentOutOfRangeException.ThrowIfNegative(schemaVersion);
        ArgumentNullException.ThrowIfNull(membership);
        return new StoreRegistration(name, schemaVersion, singleNode,
            services => SeyirHost.AddStores<TLease, TFlow, TJournal, TQueue, TLane, TSettings, TCatalog, TNexus>(services, membership));
    }
}
