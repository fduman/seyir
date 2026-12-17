using System.Globalization;
using System.Diagnostics.CodeAnalysis;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Npgsql;
using OpenTelemetry.Logs;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;
using OpenTelemetry.Trace;
using Seyir.Core.Ports;
using Seyir.Features.Diagnostics;
using Seyir.Features.Node;
using Seyir.Features.WorkflowApi;
using Seyir.Observability;
using Seyir.Persistence;
using Seyir.Persistence.Mongo;
using Seyir.Persistence.Postgres;
using Seyir.Persistence.Sqlite;

namespace Seyir.Server;

/// <summary>
/// Composition root: adapter seçimi, açılışta migration, düğüm, gRPC ve OTel burada birleşir.
/// Program ve uçtan uca SDK testleri aynı kurulumu kullanır.
/// </summary>
public static class SeyirHost
{
    /// <summary>
    /// Store'lar kendi tipleriyle kaydedilir, arayüzlerden ise ölçüm sarmalayıcısıyla verilir (persistence_* metrikleri).
    /// </summary>
    internal static void AddStores<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TLease, [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TFlow, [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TJournal,
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TQueue, [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TLane, [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TSettings,
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TCatalog,
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TNexus>(
        IServiceCollection services,
        Func<IServiceProvider, IMembershipStore> membership)
        where TLease : class, ICellLeaseStore where TFlow : class, IFlowStore where TJournal : class, IJournalStore
        where TQueue : class, ICellQueueStore where TLane : class, ILaneStore where TSettings : class, IClusterSettingsStore where TCatalog : class, ICatalogStore
        where TNexus : class, INexusEndpointStore
    {
        services.AddSingleton<TLease>().AddSingleton<TFlow>().AddSingleton<TJournal>().AddSingleton<TQueue>().AddSingleton<TLane>()
            .AddSingleton<TSettings>().AddSingleton<TCatalog>().AddSingleton<TNexus>();
        services.AddSingleton<ICellLeaseStore>(sp => new MeteredCellLeaseStore(sp.GetRequiredService<TLease>(), sp.GetRequiredService<SeyirMetrics>()));
        services.AddSingleton<IFlowStore>(sp => new MeteredFlowStore(sp.GetRequiredService<TFlow>(), sp.GetRequiredService<SeyirMetrics>()));
        services.AddSingleton<IJournalStore>(sp => new MeteredJournalStore(sp.GetRequiredService<TJournal>(), sp.GetRequiredService<SeyirMetrics>()));
        services.AddSingleton<ICellQueueStore>(sp => new MeteredCellQueueStore(sp.GetRequiredService<TQueue>(), sp.GetRequiredService<SeyirMetrics>()));
        services.AddSingleton<ILaneStore>(sp => new MeteredLaneStore(sp.GetRequiredService<TLane>(), sp.GetRequiredService<SeyirMetrics>()));
        services.AddSingleton<IClusterSettingsStore>(sp => new MeteredClusterSettingsStore(sp.GetRequiredService<TSettings>(), sp.GetRequiredService<SeyirMetrics>()));
        services.AddSingleton<IMembershipStore>(sp => new MeteredMembershipStore(membership(sp), sp.GetRequiredService<SeyirMetrics>()));
        services.AddSingleton<ICatalogStore>(sp => new MeteredCatalogStore(sp.GetRequiredService<TCatalog>(), sp.GetRequiredService<SeyirMetrics>()));
        services.AddSingleton<INexusEndpointStore>(sp => new MeteredNexusEndpointStore(sp.GetRequiredService<TNexus>(), sp.GetRequiredService<SeyirMetrics>()));
    }

    /// <summary>
    /// İstemci değerleriyle etiketlenen metriklerin (<see cref="SeyirMetrics.IsHighCardinality"/>) seri sınırı (OTel
    /// cardinality limit): namespace × operation gibi çarpımlar için 2000'lik varsayılan dar kalır.
    /// </summary>
    public const int MetricCardinalityLimit = 20_000;

    /// <summary>
    /// Öbür metriklerin seri sınırı (OTel varsayılanı). OTel noktaları sınır kadar baştan ayırdığı için yüksek sınır
    /// herkese verilmez (bkz. <see cref="SeyirMetrics.IsHighCardinality"/>).
    /// </summary>
    public const int LowMetricCardinalityLimit = 2_000;

    /// <summary>
    /// Metrik ve trace'ler yalnızca OTLP adresi verilmiş sinyal için dışa aktarılır: ortak adres (<c>Seyir:Otlp:Endpoint</c>
    /// ya da <c>OTEL_EXPORTER_OTLP_ENDPOINT</c>) ikisini, <c>..._METRICS_ENDPOINT</c> ve <c>..._TRACES_ENDPOINT</c> yalnızca
    /// kendi sinyalini açar (ortam değişkeni, appsettings ya da komut satırı). Yoksa collector'a boşuna bağlanılmaz.
    /// <c>Seyir:Otlp:Endpoint</c> standart anahtar verilmemişse ona yazılır (verilmişse o geçer). Protokol, başlıklar ve
    /// trace örneklemesi standart anahtarlarla (OTEL_EXPORTER_OTLP_PROTOCOL, ..._HEADERS, OTEL_TRACES_SAMPLER,
    /// OTEL_TRACES_SAMPLER_ARG). Kaynak: service.name=seyir (OTEL_SERVICE_NAME değiştirir), service.version, service.instance.id
    /// düğüm kimliği. Seri sınırı istemci değerleriyle etiketlenen metriklerde <see cref="MetricCardinalityLimit"/>, öbürlerinde <see cref="LowMetricCardinalityLimit"/>. Loglar yalnızca
    /// <c>OTEL_EXPORTER_OTLP_LOGS_ENDPOINT</c> verilince ve yalnızca <see cref="LogLevel.Warning"/> ve üstü gider
    /// (<see cref="OtlpLogLevel"/>); ortak adres logları açmaz. Konsol logu her durumda kalır.
    /// </summary>
    private static void AddTelemetryExport(IServiceCollection services, ConfigurationManager config, string nodeId)
    {
        if (config["Seyir:Otlp:Endpoint"] is { Length: > 0 } endpoint)
        {
            if (!Uri.TryCreate(endpoint, UriKind.Absolute, out _))
            {
                throw new InvalidOperationException($"Seyir:Otlp:Endpoint must be an absolute URI, not '{endpoint}'.");
            }
            if (string.IsNullOrEmpty(config["OTEL_EXPORTER_OTLP_ENDPOINT"]))
            {
                config["OTEL_EXPORTER_OTLP_ENDPOINT"] = endpoint;
            }
        }
        bool common = !string.IsNullOrEmpty(config["OTEL_EXPORTER_OTLP_ENDPOINT"]);
        bool metrics = common || !string.IsNullOrEmpty(config["OTEL_EXPORTER_OTLP_METRICS_ENDPOINT"]);
        bool traces = common || !string.IsNullOrEmpty(config["OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"]);
        bool logs = !string.IsNullOrEmpty(config["OTEL_EXPORTER_OTLP_LOGS_ENDPOINT"]);
        if (!metrics && !traces && !logs)
        {
            return;
        }
        string version = typeof(SeyirHost).Assembly.GetName().Version?.ToString() ?? "0.0.0";
        var otel = services.AddOpenTelemetry()
            .ConfigureResource(r => r.AddService(config["OTEL_SERVICE_NAME"] is { Length: > 0 } name ? name : "seyir",
                serviceVersion: version, serviceInstanceId: nodeId));
        if (metrics)
        {
            otel.WithMetrics(m => m.AddMeter(SeyirMetrics.Name)
                .AddView(i => new MetricStreamConfiguration
                {
                    CardinalityLimit = SeyirMetrics.IsHighCardinality(i.Name) ? MetricCardinalityLimit : LowMetricCardinalityLimit,
                })
                .AddOtlpExporter());
        }
        if (traces)
        {
            otel.WithTracing(t => t.AddSource(Core.SeyirTracing.Name).AddOtlpExporter());
        }
        if (logs)
        {
            otel.WithLogging(l => l.AddOtlpExporter(), o => o.IncludeFormattedMessage = true);
            // Yalnızca OTLP sağlayıcısına: konsolun seviyesi değişmez. Koddaki kural yapılandırmadakinden sonra eklenir, geçerli olan budur.
            services.AddLogging(l => l.AddFilter<OpenTelemetryLoggerProvider>(null, OtlpLogLevel));
        }
    }

    /// <summary>OTLP'ye giden logların en düşük seviyesi (konsol logu etkilenmez).</summary>
    public const LogLevel OtlpLogLevel = LogLevel.Warning;

    public static Task<WebApplication> BuildAsync(string[] args) => BuildAsync(args, schemaSteps: null);

    /// <summary>
    /// MongoDB ayarları: <c>Seyir:Mongo:Database</c> (varsayılan <c>seyir</c>) ve <c>Seyir:Mongo:FenceStripes</c> (cell başına
    /// fence şeridi, varsayılan 64; bütün düğümler aynı değeri kullanmalı). Havuz boyutu gibi istemci ayarları bağlantı
    /// dizesindedir (<c>maxPoolSize</c>).
    /// </summary>
    internal static MongoStoreOptions MongoOptionsOf(IConfiguration config)
    {
        var options = new MongoStoreOptions();
        if (config["Seyir:Mongo:Database"] is { Length: > 0 } database)
        {
            options = options with { Database = database };
        }
        if (config["Seyir:Mongo:FenceStripes"] is { } stripesText)
        {
            options = options with
            {
                FenceStripes = int.TryParse(stripesText, NumberStyles.None, CultureInfo.InvariantCulture, out int stripes) && stripes >= 1
                    ? stripes
                    : throw new InvalidOperationException($"Seyir:Mongo:FenceStripes must be a positive integer, not '{stripesText}'."),
            };
        }
        return options;
    }

    /// <summary>MongoDB migration'ı için bağlantı yerine geçen boş nesne (istemci havuzu bağlamda).</summary>
    private sealed class NoConnection : IAsyncDisposable
    {
        public static readonly NoConnection Instance = new();

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    /// <summary>
    /// Seyir'in PostgreSQL bağlantı varsayılanları (bağlantı dizesinde verilenler geçerli):
    /// <c>No Reset On Close=true</c> (SET, LISTEN, geçici tablo yok; tek oturum durumu migration'ın advisory lock'u, onu
    /// <see cref="PostgresSchemaSession"/> koşulsuz bırakır; her havuz dönüşündeki
    /// <c>DISCARD ALL</c> gereksiz) ve <c>Max Auto Prepare=64</c> (sık ifadeler sunucuda hazırlanır, her seferinde yeniden
    /// ayrıştırılıp planlanmaz). Hazırlanmış ifadeler şema değişince geçersizleşebilir: sorgular sütunları adıyla seçer ve
    /// şema izleyicisi sürüm değişince havuzu boşaltır (<see cref="WatchSchemaAsync"/>).
    /// <c>Options=-c idle_in_transaction_session_timeout=10s</c>: transaction ortasında donan ya da ağdan kopan bir düğümün
    /// oturumu sunucuda sonlandırılır. Yoksa cell kirasındaki paylaşımlı kilit (<c>FOR SHARE</c>) kalır ve başka düğümün
    /// cell'i devralması süresiz bekler. Seyir'in transaction'ları milisaniyeler sürer. <c>Options</c> verilmişse (PgBouncer
    /// başlangıç seçeneklerini reddeder: <c>Options=</c>) eklenmez.
    /// </summary>
    public static string PostgresConnectionString(string configured)
    {
        var builder = new NpgsqlConnectionStringBuilder(configured);
        if (!HasKey(configured, "No Reset On Close", "NoResetOnClose"))
        {
            builder.NoResetOnClose = true;
        }
        if (!HasKey(configured, "Max Auto Prepare", "MaxAutoPrepare"))
        {
            builder.MaxAutoPrepare = 64;
        }
        if (!HasKey(configured, "Options"))
        {
            builder.Options = "-c idle_in_transaction_session_timeout=10s";
        }
        return builder.ConnectionString;

        static bool HasKey(string text, params string[] names)
        {
            var given = new System.Data.Common.DbConnectionStringBuilder { ConnectionString = text };
            // Boş değerli anahtar (ör. "Options=") ayrıştırmada düşer; açıkça verilmiş sayılır.
            return names.Any(n => given.ContainsKey(n) || System.Text.RegularExpressions.Regex.IsMatch(text,
                $@"(^|;)\s*{System.Text.RegularExpressions.Regex.Escape(n)}\s*=", System.Text.RegularExpressions.RegexOptions.IgnoreCase));
        }
    }

    /// <summary>Üyelik havuzunun üst sınırı: heartbeat ve canlı üye listesi (şema izleyicisi, küme sayfası) aynı anda koşabilsin.</summary>
    public const int MembershipPoolSize = 2;

    /// <summary>
    /// Üyeliğin (heartbeat) kendi küçük bağlantı havuzu. İş yükünün havuzu dolduğunda heartbeat bağlantı sırasında beklemez;
    /// yoksa yoğun ama sağlıklı düğümler birbirini ölü sayar, cell'ler sürekli el değiştirir ve küme kendini toparlayamaz.
    /// </summary>
    public static NpgsqlDataSource MembershipDataSource(string configured)
    {
        var settings = new NpgsqlConnectionStringBuilder(PostgresConnectionString(configured))
        {
            MinPoolSize = 0, // iş havuzu için verilen alt sınır bu havuzun üst sınırını aşabilir
            MaxPoolSize = MembershipPoolSize,
        };
        return new NpgsqlDataSourceBuilder(settings.ConnectionString) { Name = NodeLoadMonitor.MembershipPool }.Build();
    }

    /// <summary>Port ayarı: verilmemişse null; geçersizse açılış durur (sessizce varsayılana düşmez).</summary>
    private static int? PortOf(ConfigurationManager config, string key) =>
        config[key] is not { } text ? null
        : int.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture, out int port) && port is > 0 and <= 65535
            ? port : throw new InvalidOperationException($"{key} must be a port number (1-65535), not '{text}'.");

    /// <param name="args">Komut satırı (yapılandırma).</param>
    /// <param name="schemaSteps">Şema adımları; verilmezse deponun adımları. Testler kademeli yükseltmeyi sahte bir
    /// contract adımıyla dener.</param>
    public static Task<WebApplication> BuildAsync(string[] args, IReadOnlyList<ISchemaStep>? schemaSteps) =>
        BuildAsync(args, schemaSteps, stores: null);

    /// <param name="args">Komut satırı (yapılandırma).</param>
    /// <param name="schemaSteps">Şema adımları; verilmezse deponun adımları. <paramref name="stores"/> ile birlikte verilemez.</param>
    /// <param name="stores">Dışarıdan verilen depo (yük testi ve test sunucuları, bkz. <see cref="StoreRegistration"/>);
    /// verilirse <c>Seyir:Store</c> seçimi ve şema migration'ı çalışmaz. Üretim sunucusu vermez.</param>
    public static async Task<WebApplication> BuildAsync(string[] args, IReadOnlyList<ISchemaStep>? schemaSteps, StoreRegistration? stores)
    {
        var builder = WebApplication.CreateBuilder(args);
        var config = builder.Configuration;
        // Varsayılan log düzeyleri (ASP.NET Core şablonunun appsettings'i gibi): istek başına "Request starting/finished"
        // ve "Executing endpoint" satırları yükte saniyede binlerce satır olur; konsol log kuyruğu dolunca istekler
        // bekler. En alttaki kaynak: appsettings, ortam değişkeni ve komut satırı hepsini geçersiz kılar.
        config.Sources.Insert(0, new Microsoft.Extensions.Configuration.Memory.MemoryConfigurationSource
        {
            InitialData = new Dictionary<string, string?>
            {
                ["Logging:LogLevel:Default"] = "Information",
                ["Logging:LogLevel:Microsoft.AspNetCore"] = "Warning",
                // HostingApplicationDiagnostics, bu logger Critical'da açıkken her istekte bir Activity ve log scope açar;
                // TelemetryInterceptor o activity'yi zaten ebeveyn yapmaz (dışa aktarılmaz). Kategorinin diğer satırı başlangıç
                // hatasıdır (ApplicationError); istisna yine fırlatılır, host açılmaz.
                ["Logging:LogLevel:Microsoft.AspNetCore.Hosting.Diagnostics"] = "None",
            },
        });
        // Ayrıntılı teşhis logu: satırlara zaman damgası; gRPC'nin hata başına bir satırlık (metot adı taşımayan) bilgi logu
        // yerine DiagnosticsLog'un türlere göre toplamı. Bunlar da varsayılandır: açıkça verilen log ayarı geçerlidir.
        bool diagnosticsLog = BoolOf(config, "Seyir:Diagnostics:Log", false);
        if (diagnosticsLog)
        {
            config.Sources.Insert(0, new Microsoft.Extensions.Configuration.Memory.MemoryConfigurationSource
            {
                InitialData = new Dictionary<string, string?>
                {
                    ["Logging:LogLevel:Grpc"] = "Warning",
                    ["Logging:Console:FormatterName"] = "simple",
                    ["Logging:Console:FormatterOptions:TimestampFormat"] = "yyyy-MM-dd'T'HH:mm:ss.fff'Z' ",
                    ["Logging:Console:FormatterOptions:UseUtcTimestamp"] = "true",
                    ["Logging:Console:FormatterOptions:SingleLine"] = "true",
                },
            });
        }
        if (stores is not null)
        {
            // Çelişen girdi sessizce yok sayılmaz: dışarıdan verilen depo varken yapılandırmadaki seçim ya da şema adımları hatadır.
            if (config["Seyir:Store"] is { } configured)
            {
                throw new InvalidOperationException($"Seyir:Store ('{configured}') must not be set when the host is given the '{stores.Name}' store.");
            }
            if (schemaSteps is not null)
            {
                throw new ArgumentException($"Schema steps cannot be given with the '{stores.Name}' store: it runs no migration.", nameof(schemaSteps));
            }
            if (stores.SingleNode && !string.IsNullOrEmpty(config["Seyir:Address"]))
            {
                throw new InvalidOperationException($"The '{stores.Name}' store supports a single node only; Seyir:Address must not be set.");
            }
        }
        string store = stores?.Name ?? config["Seyir:Store"] ?? "sqlite";
        // Dışarıdan verilen depoda şema adımı yok (migration çalışmaz); şema sürümünü kayıt bildirir.
        IReadOnlyList<ISchemaStep>? steps = stores is not null ? null
            : schemaSteps ?? store switch { "sqlite" => SqliteSchema.Steps, "mongodb" => MongoSchema.Steps, _ => PostgresSchema.Steps };

        if (stores is not null)
        {
            stores.Register(builder.Services);
        }
        else
        {
            switch (store)
            {
                case "sqlite":
                    builder.Services.AddSingleton(sp => new SqliteDatabase(config["Seyir:Sqlite:ConnectionString"] ?? "Data Source=seyir.db",
                        sp.GetRequiredService<Core.NodeCounters>()));
                    AddStores<SqliteCellLeaseStore, SqliteFlowStore, SqliteJournalStore, SqliteCellQueueStore, SqliteLaneStore,
                        SqliteClusterSettingsStore, SqliteCatalogStore, SqliteNexusEndpointStore>(builder.Services, sp => new SqliteMembershipStore(sp.GetRequiredService<SqliteDatabase>()));
                    break;
                case "postgres":
                    string PostgresSetting() =>
                        config["Seyir:Postgres:ConnectionString"] ?? throw new InvalidOperationException("Seyir:Postgres:ConnectionString is required.");
                    builder.Services.AddSingleton(_ => NpgsqlDataSource.Create(PostgresConnectionString(PostgresSetting())));
                    builder.Services.AddKeyedSingleton(NodeLoadMonitor.MembershipPool, (_, _) => MembershipDataSource(PostgresSetting()));
                    AddStores<PostgresCellLeaseStore, PostgresFlowStore, PostgresJournalStore, PostgresCellQueueStore, PostgresLaneStore,
                        PostgresClusterSettingsStore, PostgresCatalogStore, PostgresNexusEndpointStore>(builder.Services, sp => new PostgresMembershipStore(sp.GetRequiredKeyedService<NpgsqlDataSource>(NodeLoadMonitor.MembershipPool)));
                    break;
                case "mongodb":
                    builder.Services.AddSingleton(_ => MongoContext.Create(
                        config["Seyir:Mongo:ConnectionString"] ?? throw new InvalidOperationException("Seyir:Mongo:ConnectionString is required."),
                        MongoOptionsOf(config)));
                    AddStores<MongoCellLeaseStore, MongoFlowStore, MongoJournalStore, MongoCellQueueStore, MongoLaneStore,
                        MongoClusterSettingsStore, MongoCatalogStore, MongoNexusEndpointStore>(builder.Services, sp => new MongoMembershipStore(sp.GetRequiredService<MongoContext>()));
                    break;
                default:
                    throw new NotSupportedException($"Unknown store '{store}'. Supported: sqlite, postgres, mongodb.");
            }
        }

        // Kaos testi (eng/load/chaos3.sh): kaydırılabilir duvar saati ve onu ayarlayan uç nokta. Üretimde kapalı.
        bool chaos = config["Seyir:Chaos:Enabled"] is { } chaosValue && (bool.TryParse(chaosValue, out bool chaosOn)
            ? chaosOn : throw new InvalidOperationException($"Seyir:Chaos:Enabled must be true or false, not '{chaosValue}'."));
        TimeProvider time = chaos ? new ChaosTimeProvider() : TimeProvider.System;
        builder.Services.AddSingleton(time);

        // Temporal SDK'larının varsayılan adresi: 7233, düz metin HTTP/2 (h2c). TLS henüz yok.
        int port = PortOf(config, "Seyir:Port") ?? 7233;
        // Düğümler arası trafik (iç servis, iletilen istekler) ayrı portta: güvenlik duvarıyla küme ağına kapatılabilsin.
        int internalPort = PortOf(config, "Seyir:InternalPort") ?? port + 1;
        if (internalPort == port)
        {
            throw new InvalidOperationException("Seyir:InternalPort must differ from Seyir:Port.");
        }
        // Kimlik doğrulama yok (silme RPC'leri dahil): küme adresi (Seyir:Address) verilmemiş tek düğüm yalnızca bu
        // makineden ulaşılabilir. Seyir:Bind=any (konteyner, başka makinedeki istemciler) ya da loopback açıkça seçer.
        bool loopback = config["Seyir:Bind"] switch
        {
            null or "" => string.IsNullOrEmpty(config["Seyir:Address"]),
            { } bind when bind.Equals("loopback", StringComparison.OrdinalIgnoreCase) => true,
            { } bind when bind.Equals("any", StringComparison.OrdinalIgnoreCase) => false,
            { } bind => throw new InvalidOperationException($"Seyir:Bind must be loopback or any, not '{bind}'."),
        };
        builder.WebHost.ConfigureKestrel(k =>
        {
            // Bir worker bütün long poll'larını tek bağlantıdan açar; varsayılan 100 akış sınırı yanıtları poll'ların
            // arkasına düşürürdü.
            k.Limits.Http2.MaxStreamsPerConnection = 10_000;
            // Yarı açık bağlantıları (worker kayboldu) fark et: yoksa o bağlantıdaki poll iş alıp kimseye veremezdi.
            k.Limits.Http2.KeepAlivePingDelay = TimeSpan.FromSeconds(30);
            k.Limits.Http2.KeepAlivePingTimeout = TimeSpan.FromSeconds(20);
            foreach (int listenPort in new[] { port, internalPort })
            {
                if (loopback)
                {
                    k.ListenLocalhost(listenPort, listen => listen.Protocols = HttpProtocols.Http2);
                }
                else
                {
                    k.ListenAnyIP(listenPort, listen => listen.Protocols = HttpProtocols.Http2);
                }
            }
        });

        int schemaVersion = steps is null ? stores!.SchemaVersion : new MigrationRunner(steps, TimeProvider.System).LatestVersion;
        var nodeOptions = new SeyirNodeOptions { SchemaVersion = schemaVersion };
        nodeOptions = nodeOptions with
        {
            NodeId = config["Seyir:NodeId"] ?? nodeOptions.NodeId,
            ClusterName = config["Seyir:ClusterName"] is { Length: > 0 } clusterName ? clusterName : nodeOptions.ClusterName,
            PersistenceStore = store,
            Time = time,
            // Diğer düğümlerin bu düğüme ulaştığı iç adres (iç port); tek düğümde yerel adres yeter.
            Address = config["Seyir:Address"] ?? $"localhost:{internalPort}",
            // Küme kurulurken kalıcı olarak yazılır: yanlış yazılmış değer sessizce varsayılana düşmesin.
            CellCount = config["Seyir:CellCount"] is { } cellText
                ? int.TryParse(cellText, NumberStyles.None, CultureInfo.InvariantCulture, out int cells) && cells > 0
                    ? cells : throw new InvalidOperationException($"Seyir:CellCount must be a positive integer, not '{cellText}'.")
                : nodeOptions.CellCount,
            // Cell başına bellekte tutulan flow sayısı (Temporal: history.cacheMaxSize); küme analizinin flow cache bulgusu bunu önerir.
            Engine = nodeOptions.Engine with
            {
                MaxCachedFlows = config["Seyir:Engine:MaxCachedFlows"] is { } cachedText
                    ? int.TryParse(cachedText, NumberStyles.None, CultureInfo.InvariantCulture, out int cached) && cached is >= 10 and <= 100_000
                        ? cached : throw new InvalidOperationException($"Seyir:Engine:MaxCachedFlows must be an integer between 10 and 100000 (per cell), not '{cachedText}'.")
                    : nodeOptions.Engine.MaxCachedFlows,
                // Aynı önbelleğin bellek sınırı (Temporal: history.hostLevelCacheMaxSizeBytes; orada düğüm geneli ve varsayılan kapalı): payload'ı büyük flow'lar sayıdan önce buna takılır.
                MaxCachedBytes = config["Seyir:Engine:MaxCachedMegabytes"] is { } megabytesText
                    ? int.TryParse(megabytesText, NumberStyles.None, CultureInfo.InvariantCulture, out int megabytes) && megabytes is >= 1 and <= 16_384
                        ? (long)megabytes << 20 : throw new InvalidOperationException($"Seyir:Engine:MaxCachedMegabytes must be an integer between 1 and 16384 (per cell), not '{megabytesText}'.")
                    : nodeOptions.Engine.MaxCachedBytes,
            },
            // Poller ölçekleme önerileri (Temporal: PollerScalingDecision) ve worker'ların otomatik katılımı.
            Lanes = nodeOptions.Lanes with
            {
                PollerScaling = BoolOf(config, "Seyir:PollerScaling:Enabled", nodeOptions.Lanes.PollerScaling),
                // Aynı öncelikte işlerin fairness anahtarları arasında paylaştırılması (Temporal: matching.enableFairness).
                Fairness = BoolOf(config, "Seyir:Matching:Fairness", nodeOptions.Lanes.Fairness),
            },
            PollerAutoscalingAutoEnroll = BoolOf(config, "Seyir:PollerScaling:AutoEnroll", nodeOptions.PollerAutoscalingAutoEnroll),
            // Batch işleri (Temporal: frontend.MaxConcurrentBatchOperationPerNamespace, worker.BatcherRPS).
            Batch = nodeOptions.Batch with
            {
                MaxConcurrentPerNamespace = PositiveIntOf(config, "Seyir:Batch:MaxConcurrentPerNamespace", nodeOptions.Batch.MaxConcurrentPerNamespace),
                // 0 ya da verilmezse tavan yok.
                MaxOperationsPerSecond = NonNegativeIntOf(config, "Seyir:Batch:MaxOperationsPerSecond", nodeOptions.Batch.MaxOperationsPerSecond),
                MaxConcurrentOperations = PositiveIntOf(config, "Seyir:Batch:MaxConcurrentOperations", nodeOptions.Batch.MaxConcurrentOperations),
            },
            // Kural kalkınca ertelenen işlerin salınma hızı (düğüm başına, saniyede).
            RuleReleasesPerSecond = PositiveIntOf(config, "Seyir:Rules:ReleasesPerSecond", nodeOptions.RuleReleasesPerSecond),
            // Güvenlik anahtarı: yanlış yazılmış değer sessizce "açık" sayılmasın.
            StickyExecution = config["Seyir:StickyExecution"] is not { } stickyValue || (bool.TryParse(stickyValue, out bool sticky)
                ? sticky : throw new InvalidOperationException($"Seyir:StickyExecution must be true or false, not '{stickyValue}'.")),
            // Temporal: system.enableActivityEagerExecution (Temporal'da da varsayılan açık).
            EagerActivityExecution = BoolOf(config, "Seyir:EagerActivityExecution", nodeOptions.EagerActivityExecution),
            // Geliştirme: kayıtsız namespace ilk kullanımda kaydedilir (Temporal'da kayıt zorunlu).
            AutoRegisterNamespaces = config["Seyir:Namespaces:AutoRegister"] is { } autoValue && (bool.TryParse(autoValue, out bool auto)
                ? auto : throw new InvalidOperationException($"Seyir:Namespaces:AutoRegister must be true or false, not '{autoValue}'.")),
            // Temporal: frontend.enableTokenNamespaceEnforcement. Kapalıyken görev jetonu namespace uyuşmazlığı yalnızca sayılır.
            EnforceTokenNamespace = BoolOf(config, "Seyir:Namespaces:EnforceTokenNamespace", nodeOptions.EnforceTokenNamespace),
            // Temporal: worker.protectedNamespaces (virgülle ayrılmış). Verilmezse default ve temporal-system; boş değer hiçbirini korumaz.
            ProtectedNamespaces = config["Seyir:Namespaces:Protected"]?
                .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries),
            // Testler alt sınırı Seyir:Testing:NamespaceDeleteGrace ile aşar (tek düğüm; üretimde kullanılmaz).
            NamespaceDeleteGrace = config["Seyir:Testing:NamespaceDeleteGrace"] is { } testGrace
                ? IntervalOf("Seyir:Testing:NamespaceDeleteGrace", testGrace, TimeSpan.FromMilliseconds(100), TimeSpan.FromHours(1))
                : config["Seyir:Namespaces:DeleteGrace"] is { } grace
                    ? IntervalOf("Seyir:Namespaces:DeleteGrace", grace, Core.Realms.NamespaceRegistry.MinimumDeleteGrace, TimeSpan.FromHours(1))
                    : null,
            NamespacePurgeInterval = config["Seyir:Namespaces:PurgeInterval"] is { } purge
                ? IntervalOf("Seyir:Namespaces:PurgeInterval", purge, TimeSpan.FromMilliseconds(100), TimeSpan.FromMinutes(10))
                : TimeSpan.FromSeconds(5),
            // Üyelik zamanlaması: çöken düğümün cell'leri ~TTL + heartbeat sonra devralınır. Kayıt süresi veritabanının saatiyle
            // her düğümün kendi TTL'inden hesaplanır; farklı değerli (ör. eski sürüm) düğümler aynı kümede çalışabilir.
            HeartbeatInterval = config["Seyir:HeartbeatInterval"] is { } beat
                ? IntervalOf("Seyir:HeartbeatInterval", beat, TimeSpan.FromMilliseconds(100), TimeSpan.FromSeconds(30))
                : nodeOptions.HeartbeatInterval,
            MembershipTtl = config["Seyir:MembershipTtl"] is { } ttl
                ? IntervalOf("Seyir:MembershipTtl", ttl, TimeSpan.FromMilliseconds(300), TimeSpan.FromMinutes(5))
                : nodeOptions.MembershipTtl,
            // Düzgün kapanışta cell'ler bırakıldıktan sonra sunucunun açık kaldığı süre (istekler yeni sahiplere iletilir).
            ShutdownLameDuck = config["Seyir:ShutdownLameDuck"] is { } lameDuck
                ? IntervalOf("Seyir:ShutdownLameDuck", lameDuck, TimeSpan.Zero, TimeSpan.FromSeconds(30))
                : nodeOptions.ShutdownLameDuck,
        };
        if (nodeOptions.MembershipTtl < nodeOptions.HeartbeatInterval * 3)
        {
            throw new InvalidOperationException(
                $"Seyir:MembershipTtl ({nodeOptions.MembershipTtl}) must be at least three times Seyir:HeartbeatInterval ({nodeOptions.HeartbeatInterval}).");
        }
        // Kapanış süresi (cell devri + topal ördek + bağlantıların boşalması). Kubernetes'in terminationGracePeriodSeconds'ından
        // (varsayılan 30 sn) kısa olmalı: süreç öldürülmeden üyelikten ayrılsın.
        var shutdownTimeout = config["Seyir:ShutdownTimeout"] is { } shutdownText
            ? IntervalOf("Seyir:ShutdownTimeout", shutdownText, TimeSpan.FromSeconds(1), TimeSpan.FromMinutes(10))
            : TimeSpan.FromSeconds(25);
        builder.Services.Configure<HostOptions>(o => o.ShutdownTimeout = shutdownTimeout);
        // Üyelik kaydından sonra, cell sahiplenmeden önce şema yeniden denetlenir (migration altyapısı aşağıda kurulur).
        Func<CancellationToken, ValueTask>? verifySchema = null;
        // Şema adımı yoksa (dışarıdan verilen depo) her sürüm bir biçim düzeyidir: bütün özellikler açık.
        var format = new ClusterFormat(steps?
            .Where(s => s.Phase == MigrationPhase.Contract).Select(s => s.Version));
        builder.Services.AddSingleton(format);
        // Motorun commit edilmiş işlem gözlemleri (workflow, activity, task metrikleri) metriklere.
        builder.Services.AddSingleton(sp => nodeOptions with
        {
            Engine = nodeOptions.Engine with { Observer = sp.GetRequiredService<SeyirMetrics>(), Counters = sp.GetRequiredService<Core.NodeCounters>() },
            // Lane öncelik sırası bütün düğümler onu tanıyana kadar kapalı: eski düğümler yeni biçimli lane işlerini okuyamaz.
            Lanes = nodeOptions.Lanes with { PriorityEnabled = () => format.Supports(Core.Queues.RecordFormats.LanePriority) },
            // ReSharper disable once AccessToModifiedClosure // aşağıda, host başlamadan önce atanır
            VerifySchemaAfterJoin = ct => verifySchema is { } verify ? verify(ct) : ValueTask.CompletedTask,
            BatchWakes = sp.GetRequiredService<Features.Batch.BatchRunner>(),
        });
        // Batch yürütücüsü hedeflere işlemi bu düğümün kendi SDK portundan uygular (Temporal: batcher frontend'i çağırır):
        // yönlendirme, doğrulama ve hata eşlemesi normal istekteki gibi.
        builder.Services.AddSingleton(_ => new BatchChannel(port));
        builder.Services.AddSingleton(sp => new Features.Batch.BatchRunner(
            () => sp.GetRequiredService<BatchChannel>().Client, nodeOptions.Batch, sp.GetRequiredService<INodeEvents>(), nodeOptions.Time));
        // Temporal: metrics.breakdownByTaskQueue (varsayılan açık); yüksek kardinalitede kapatılabilir.
        bool breakdownByTaskQueue = config["Seyir:Metrics:BreakdownByTaskQueue"] is not { } breakdown || (bool.TryParse(breakdown, out bool b)
            ? b : throw new InvalidOperationException($"Seyir:Metrics:BreakdownByTaskQueue must be true or false, not '{breakdown}'."));
        builder.Services.AddSingleton(sp => new SeyirMetrics(sp.GetRequiredService<System.Diagnostics.Metrics.IMeterFactory>())
        {
            BreakdownByTaskQueue = breakdownByTaskQueue,
            QueueReads = sp.GetRequiredService<Core.NodeCounters>().QueueReads,
            AlarmOutcomes = sp.GetRequiredService<Core.NodeCounters>().AlarmOutcomes,
        });
        builder.Services.AddSingleton<INodeEvents, LoggingNodeEvents>();
        builder.Services.AddSingleton<Core.NodeCounters>(); // iç sayaçlar: cell yazı bileti, flow cache, SQLite yazarı (küme analizi)
        // Düğüm iç çağrılar için kanal havuzunu kullanır; havuz da düğümün canlı üye listesini (çağrı anında) okur.
        builder.Services.AddSingleton(sp => new PeerClients(nodeOptions.NodeId, internalPort, () => sp.GetRequiredService<SeyirNode>().LiveAddresses,
            new TracingClientInterceptor()));
        builder.Services.AddSingleton<IPeerNodes>(sp => sp.GetRequiredService<PeerClients>());
        builder.Services.AddSingleton<SeyirNode>();
        builder.Services.AddSingleton<ClusterDescriber>(); // yönetim servisinin görüntüsü (kısa süre paylaşılır)
        builder.Services.AddSingleton<TaskQueueDiagnostics>(); // yönetim servisinin task queue teşhisi
        builder.Services.AddSingleton<WorkflowDiagnostics>(); // yönetim servisinin workflow teşhisi
        builder.Services.AddSingleton<NodeLoadMonitor>(); // sürekli açık yük örnekleyici (küme analizi)
        builder.Services.AddHostedService(sp => sp.GetRequiredService<NodeLoadMonitor>());
        if (diagnosticsLog)
        {
            builder.Services.AddSingleton(new DiagnosticsLogOptions
            {
                SlowStoreCall = config["Seyir:Diagnostics:SlowStoreCall"] is { } slowCall
                    ? IntervalOf("Seyir:Diagnostics:SlowStoreCall", slowCall, TimeSpan.FromMilliseconds(1), TimeSpan.FromMinutes(1))
                    : new DiagnosticsLogOptions().SlowStoreCall,
            });
            builder.Services.AddHostedService<DiagnosticsLog>();
        }
        builder.Services.AddSingleton<ClusterDiagnostics>(); // yönetim servisinin küme analizi
        builder.Services.AddSingleton<SchedulePreview>(); // yönetim servisinin schedule önizlemesi
        builder.Services.AddSingleton<DiagnosticsLimits>(); // teşhis RPC'lerinin sınırı ve kısa süreli paylaşımı
        builder.Services.AddHostedService(sp => sp.GetRequiredService<SeyirNode>());
        builder.Services.AddSingleton<TelemetryInterceptor>();
        builder.Services.AddGrpc(o => o.Interceptors.Add<TelemetryInterceptor>());
        // gRPC health servisi (grpc.health.v1; Temporal SDK'ları ve yük dengeleyiciler sorar): düğüm hazır ve kapanmıyorsa
        // SERVING. Bilinen adlar boş ad ve WorkflowService; başka ad NOT_FOUND.
        builder.Services.AddGrpcHealthChecks(o =>
        {
            o.Services.Map("", _ => true);
            o.Services.Map(NodeHealthCheck.WorkflowService, _ => true);
        }).AddCheck<NodeHealthCheck>("seyir-node");
        AddTelemetryExport(builder.Services, config, nodeOptions.NodeId);

        var app = builder.Build();

        if (steps is null)
        {
            format.Observe(schemaVersion); // migration yok: düğüm kaydın bildirdiği şemayla açılır
        }
        else
        {
            verifySchema = await StartMigrationAsync(app, config, store, steps, nodeOptions, format);
        }

        // Kapanış: sunucu bağlantıları boşaltmadan önce long poll'lar bırakılır (yoksa kapanış süresi dolana kadar
        // beklerdi ve cell'ler bırakılıp üyelikten ayrılınmadan süreç çıkabilirdi).
        var node = app.Services.GetRequiredService<SeyirNode>();
        app.Lifetime.ApplicationStopping.Register(node.BeginDrain);
        // Metriklerde yalnızca kayıtlı namespace'ler etiket olur (istemcinin uydurduğu adlar etiket sınırını doldurmasın).
        var metrics = app.Services.GetRequiredService<SeyirMetrics>();
        metrics.NamespaceKnown = node.Namespaces.IsKnown;
        metrics.HeldWorkflows = () => node.HeldWorkflows;
        metrics.HeldTasks = () => node.ParkedTasks;
        try
        {
            await node.Namespaces.EnsureDefaultAsync(CancellationToken.None); // Temporal: "default" hazır
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // Açılışı durdurmaz: "default" ilk kullanımda da kendiliğinden kaydedilir.
            ClusterLog.DefaultNamespaceNotRegistered(app.Logger, ex);
        }

        // Temporal WorkflowService uyumlu uç noktalar (Faz 1 alt kümesi).
        app.MapGrpcService<WorkflowServiceEndpoint>();
        app.MapGrpcService<OperatorServiceEndpoint>(); // search attribute kaydı
        app.MapGrpcService<AdminServiceEndpoint>(); // Seyir yönetim servisi: küme durumu, yalnızca okur
        app.MapGrpcHealthChecksService();
        // Düğümler arası iç servis (lane'e teslim, işi flow sahibinde başlatma); yalnızca iç porttan kabul edilir.
        app.MapGrpcService<NodeServiceEndpoint>();
        if (time is ChaosTimeProvider chaosClock)
        {
            MapChaos(app, chaosClock);
        }
        return app;
    }

    /// <summary>
    /// Kaos testinin saat kaydırma uç noktası (HTTP/2, h2c): <c>GET /seyir/chaos/clock</c> kaymayı okur,
    /// <c>POST /seyir/chaos/clock?offsetMs=N</c> değiştirir (0 geri alır). Kimlik doğrulama yok: yalnızca test ortamı.
    /// </summary>
    private static void MapChaos(WebApplication app, ChaosTimeProvider clock)
    {
        ChaosLog.Enabled(app.Logger);
        // RequestDelegate biçimi: trimming/AOT uyarısı veren delege bağlamasına (parametre yansıması) gerek yok.
        app.MapGet("/seyir/chaos/clock", context => WriteOffsetAsync(context, clock));
        app.MapPost("/seyir/chaos/clock", context =>
        {
            if (!long.TryParse(context.Request.Query["offsetMs"], NumberStyles.AllowLeadingSign,
                    CultureInfo.InvariantCulture, out long offsetMs)
                || TimeSpan.FromMilliseconds(offsetMs).Duration() > ChaosTimeProvider.MaxOffset)
            {
                context.Response.StatusCode = StatusCodes.Status400BadRequest;
                return context.Response.WriteAsync(
                    $"offsetMs must be an integer within ±{(long)ChaosTimeProvider.MaxOffset.TotalMilliseconds}.\n", context.RequestAborted);
            }
            clock.Offset = TimeSpan.FromMilliseconds(offsetMs);
            ChaosLog.ClockShifted(app.Logger, offsetMs);
            return WriteOffsetAsync(context, clock);
        });

        static Task WriteOffsetAsync(HttpContext context, ChaosTimeProvider clock) =>
            context.Response.WriteAsync(string.Create(CultureInfo.InvariantCulture,
                $"offsetMs={(long)clock.Offset.TotalMilliseconds}\n"), context.RequestAborted);
    }

    /// <summary>
    /// Yayımlanan adres diğer düğümlere ulaşılmaz görünüyor mu: başka bir canlı düğüm aynı adresi kullanıyor ya da
    /// adres yerel (loopback) iken diğer düğümler başka makinede. Aynı makinedeki birden çok düğüm (yerel adres,
    /// farklı port) geçerlidir.
    /// </summary>
    private static bool UnreachableAddress(string address, IReadOnlyList<MemberRecord> others) =>
        others.Any(m => string.Equals(m.Address, address, StringComparison.OrdinalIgnoreCase))
        || (IsLoopback(address) && others.Any(m => !IsLoopback(m.Address)));

    private static bool IsLoopback(string address)
    {
        int colon = address.LastIndexOf(':');
        string host = (colon > 0 ? address[..colon] : address).Trim('[', ']');
        return host.Equals("localhost", StringComparison.OrdinalIgnoreCase)
            || (System.Net.IPAddress.TryParse(host, out var ip) && System.Net.IPAddress.IsLoopback(ip));
    }

    /// <summary>Doğru/yanlış ayarı; verilmezse varsayılan. Yanlış yazılmış değer açılışı durdurur (sessizce varsayılana düşmesin).</summary>
    internal static bool BoolOf(IConfiguration config, string key, bool fallback) =>
        config[key] is not { } text ? fallback
        : bool.TryParse(text, out bool value) ? value
        : throw new InvalidOperationException($"{key} must be true or false, not '{text}'.");

    /// <summary>Pozitif tam sayı ayarı; verilmezse varsayılan. Yanlış değer açılışı durdurur.</summary>
    internal static int PositiveIntOf(IConfiguration config, string key, int fallback) =>
        config[key] is not { } text ? fallback
        : int.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture, out int value) && value > 0 ? value
        : throw new InvalidOperationException($"{key} must be a positive integer, not '{text}'.");

    /// <summary>Sıfır ya da pozitif tam sayı ayarı; verilmezse ya da boşsa varsayılan. Yanlış değer açılışı durdurur.</summary>
    internal static int NonNegativeIntOf(IConfiguration config, string key, int fallback) =>
        config[key] is not { Length: > 0 } text ? fallback
        : int.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture, out int value) ? value
        : throw new InvalidOperationException($"{key} must be zero or a positive integer, not '{text}'.");

    /// <summary>Saniye ya da hh:mm:ss; sınırların dışı açılışı durdurur.</summary>
    internal static TimeSpan IntervalOf(string key, string value, TimeSpan min, TimeSpan max)
    {
        var interval = double.TryParse(value, NumberStyles.Float, CultureInfo.InvariantCulture, out double seconds)
            ? TimeSpan.FromSeconds(seconds)
            : TimeSpan.TryParse(value, CultureInfo.InvariantCulture, out var parsed) ? parsed
            : throw new InvalidOperationException($"{key} must be seconds or hh:mm:ss, not '{value}'.");
        return interval < min || interval > max
            ? throw new InvalidOperationException($"{key} must be between {min} and {max}, not {interval}.")
            : interval;
    }

    /// <summary>İzleyici aralığı: saniye ("30") ya da <c>hh:mm:ss</c>; 100 ms ile 1 sa arası, yoksa 30 sn.</summary>
    internal static TimeSpan WatchIntervalOf(string? value)
    {
        var interval = value is null ? TimeSpan.FromSeconds(30)
            : double.TryParse(value, NumberStyles.Float, CultureInfo.InvariantCulture, out double seconds) ? TimeSpan.FromSeconds(seconds)
            : TimeSpan.TryParse(value, CultureInfo.InvariantCulture, out var parsed) ? parsed
            : throw new InvalidOperationException($"Seyir:Migration:WatchInterval must be seconds or hh:mm:ss, not '{value}'.");
        return interval < TimeSpan.FromMilliseconds(100) || interval > TimeSpan.FromHours(1)
            ? throw new InvalidOperationException($"Seyir:Migration:WatchInterval must be between 100 ms and 1 hour, not {interval}.")
            : interval;
    }

    /// <summary>
    /// Açılış migration'ı ve şema izleyicisi (SQLite ve PostgreSQL). Düğüm kümeye katıldıktan sonra çalışacak şema
    /// doğrulama temsilcisini döner (<see cref="SeyirNodeOptions.VerifySchemaAfterJoin"/>).
    /// </summary>
    private static async Task<Func<CancellationToken, ValueTask>> StartMigrationAsync(WebApplication app, ConfigurationManager config,
        string store, IReadOnlyList<ISchemaStep> steps, SeyirNodeOptions nodeOptions, ClusterFormat format)
    {
        // Açılışta migration: veritabanı sunucudan yeniyse ya da uygulanmış bir adım değişmişse sunucu başlamaz.
        // Contract adımları küme çapında kapılıdır: diğer canlı düğümlerin bildiği en eski şema sürümüne kadar
        // uygulanır. Operatör kapıyı elle açabilir (ör. eski düğümlerin kapandığından eminse).
        // GetValue<T> trim uyarısı (IL2026) verdiği için elle ayrıştırılıyor.
        bool operatorOpenedGate = config["Seyir:Migration:ContractGateOpen"] is { } gateText && (bool.TryParse(gateText, out bool gate)
            ? gate : throw new InvalidOperationException($"Seyir:Migration:ContractGateOpen must be true or false, not '{gateText}'."));
        var members = app.Services.GetRequiredService<IMembershipStore>();
        MigrationRunner runner;
        Func<CancellationToken, Task<(IAsyncDisposable Connection, ISchemaSession Session)>> open;
        if (store == "sqlite")
        {
            var db = app.Services.GetRequiredService<SqliteDatabase>();
            runner = new MigrationRunner(steps, TimeProvider.System);
            open = async ct =>
            {
                var conn = await db.OpenAsync(ct);
                return (conn, new SqliteSchemaSession(conn));
            };
        }
        else if (store == "mongodb")
        {
            var db = app.Services.GetRequiredService<MongoContext>();
            // Standalone sunucuda transaction yok: açılış burada açık bir hatayla durur.
            await db.VerifyTopologyAsync(app.Lifetime.ApplicationStopping);
            runner = new MigrationRunner(steps, TimeProvider.System);
            open = _ => Task.FromResult<(IAsyncDisposable, ISchemaSession)>((NoConnection.Instance, new MongoSchemaSession(db)));
        }
        else
        {
            var db = app.Services.GetRequiredService<NpgsqlDataSource>();
            runner = new MigrationRunner(steps, TimeProvider.System);
            open = async ct =>
            {
                var conn = await db.OpenConnectionAsync(ct);
                return (conn, new PostgresSchemaSession(conn));
            };
        }
        format.Observe(await MigrateAsync(runner, open, members, nodeOptions, operatorOpenedGate, app.Logger, logWaits: true, startup: true));
        Func<CancellationToken, ValueTask> verifySchema = async ct =>
        {
            // Kapalı kapıyla migration: kilit altında uyumluluk denetimi. Bilinmeyen contract adımı düğümü durdurur; geçici
            // hatalar (kilit bekleme, bağlantı) geri çekilerek yeniden denenir, bu sürede cell sahiplenilmez.
            for (var delay = TimeSpan.FromMilliseconds(200); ; delay = TimeSpan.FromTicks(Math.Min(delay.Ticks * 2, TimeSpan.FromSeconds(10).Ticks)))
            {
                try
                {
                    var (connection, session) = await open(ct);
                    await using (connection)
                    await using (session)
                    {
                        await runner.MigrateAsync(session, runner.LatestVersion, MigrationRunner.ContractGateClosed, ct);
                    }
                    return;
                }
                catch (SchemaIncompatibleException ex)
                {
                    MigrationLog.Incompatible(app.Logger, ex);
                    Environment.ExitCode = 1; // süreç yöneticisi bunu hata olarak görsün
                    throw;
                }
                catch (Exception ex) when (ex is not OutOfMemoryException && !(ex is OperationCanceledException && ct.IsCancellationRequested))
                {
                    MigrationLog.VerifyRetry(app.Logger, ex);
                    await Task.Delay(delay, ct);
                }
            }
        };
        // Bekleyen contract adımı eski düğümler ayrılınca uygulanır (yeniden başlatma beklemeden); bilinmeyen bir
        // contract adımı görülürse düğüm kendini kapatır (daha yeni bir küme biçimine geçilmiş).
        var watch = WatchIntervalOf(config["Seyir:Migration:WatchInterval"]);
        app.Lifetime.ApplicationStarted.Register(() =>
            _ = WatchSchemaAsync(runner, open, members, nodeOptions, operatorOpenedGate, format, watch, app.Lifetime, app.Logger,
                // Şema değişti: havuzdaki bağlantıların sunucuda hazırlanmış ifadeleri eski tabloya göre; yeniden açılsınlar.
                store == "postgres"
                    ? () =>
                    {
                        app.Services.GetRequiredService<NpgsqlDataSource>().Clear();
                        app.Services.GetRequiredKeyedService<NpgsqlDataSource>(NodeLoadMonitor.MembershipPool).Clear();
                    }
                    : null));
        return verifySchema;
    }

    /// <summary>
    /// İki geçişli migration: önce kapı kapalıyken (yalnızca ilk contract adımına kadarki expand adımları; üyelik
    /// tablosu da bunların içinde), sonra diğer canlı düğümlerin yayımladığı şema sürümlerinden hesaplanan kapıyla.
    /// Aynı adla kayıtlı eski bir süreç (yeniden başlatma) sayılmaz. Bekleyen contract adımı, eski düğümler
    /// ayrıldıktan sonra izleyicide (<see cref="WatchSchemaAsync"/>) ya da sonraki açılışta uygulanır. Kapı geçtikten sonra katılan eski bir düğüm, bilmediği contract
    /// adımını görüp başlamayı reddeder (<see cref="MigrationRunner"/>).
    /// </summary>
    /// <returns>Uygulanmış en yüksek şema sürümü (küme biçimi).</returns>
    private static async Task<int> MigrateAsync(MigrationRunner runner,
        Func<CancellationToken, Task<(IAsyncDisposable Connection, ISchemaSession Session)>> open,
        IMembershipStore members, SeyirNodeOptions node, bool operatorOpenedGate, ILogger log, bool logWaits, bool startup = false)
    {
        await RunAsync(_ => ValueTask.FromResult(MigrationRunner.ContractGateClosed));
        IReadOnlyList<MemberRecord>? others = null;
        int gate = MigrationRunner.ContractGateClosed;
        // Kapı migration kilidi altında, o anki üye kayıtlarıyla hesaplanır: kilidi bekleyen sürede katılan eski sürüm
        // bir düğüm kaçmaz (katılan düğüm de kaydından sonra kilit altında şemayı yeniden denetler).
        var plan = await RunAsync(async ct =>
        {
            others = null;
            try
            {
                others = [.. (await members.ListLiveAsync(ct)).Where(m => m.NodeId != node.NodeId)];
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                MigrationLog.MembersUnreadable(log, ex);
            }
            // Üyelik okunamadıysa kapı kapalı kalır (güvenli taraf); operatör açtıysa açık.
            gate = operatorOpenedGate ? MigrationRunner.ContractGateOpen
                : others is null ? MigrationRunner.ContractGateClosed
                : MigrationRunner.ContractGateFor(others.Select(m => m.SchemaVersion));
            if (startup && !operatorOpenedGate && others is { Count: > 0 })
            {
                // Başka canlı düğüm varken açılışta contract adımı uygulanmaz: anlık üye listesi, kaydı geçici düşmüş
                // eski bir düğümü kaçırabilir. İzleyici bunu erteleme süresiyle (birkaç temiz denetim) yapar.
                gate = MigrationRunner.ContractGateClosed;
            }
            return gate;
        });
        if (logWaits && others is not null && UnreachableAddress(node.Address, others))
        {
            ClusterLog.UnreachableAddress(log, node.NodeId, node.Address);
        }
        if (logWaits && plan.BlockedBy is { } blocked)
        {
            MigrationLog.ContractStepWaits(log, blocked.Version, blocked.Name, gate);
        }
        return plan.Pending.Count > 0 ? Math.Max(plan.CurrentVersion, plan.Pending[^1].Version) : plan.CurrentVersion;

        async Task<MigrationPlan> RunAsync(Func<CancellationToken, ValueTask<int>> contractGate)
        {
            var (connection, session) = await open(CancellationToken.None);
            await using (connection)
            await using (session)
            {
                return await runner.MigrateAsync(session, runner.LatestVersion, contractGate, CancellationToken.None);
            }
        }
    }
    /// <summary>
    /// Açılıştan sonra düzenli. Küme biçimi en yenide değilse: eski sürüm bir üye görülmeyeli üst üste
    /// <see cref="ClearTicksBeforeContract"/> tur geçtiyse bekleyen contract adımı uygulanır (eski düğümler ayrıldı;
    /// duraklamış, kaydı geçici olarak düşmüş bir eski düğüm tek turda biçimi kapatmasın). En yenideyse uyumluluk
    /// denetlenir: bu sunucunun bilmediği bir contract adımı (daha yeni bir sürüm biçimi yükseltti) görülürse düğüm kapanır.
    /// Biçimden eski bir canlı üye görülürse kritik kayıt düşülür (o düğüm yeni verileri yanlış okur).
    /// </summary>
    private static async Task WatchSchemaAsync(MigrationRunner runner,
        Func<CancellationToken, Task<(IAsyncDisposable Connection, ISchemaSession Session)>> open,
        IMembershipStore members, SeyirNodeOptions node, bool operatorOpenedGate, ClusterFormat format, TimeSpan interval,
        IHostApplicationLifetime lifetime, ILogger log, Action? schemaChanged = null)
    {
        var ct = lifetime.ApplicationStopping;
        int clearTicks = 0;
        try
        {
            using var timer = new PeriodicTimer(interval);
            while (await timer.WaitForNextTickAsync(ct))
            {
                try
                {
                    var others = (await members.ListLiveAsync(ct)).Where(m => m.NodeId != node.NodeId).ToList();
                    // Yalnızca contract düzeyinden eski üye yanlış okur; bir expand adımı geride olması olağan (kademeli yükseltme).
                    if (others.FirstOrDefault(m => m.SchemaVersion < format.Level) is { } stale)
                    {
                        MigrationLog.OlderMemberInNewerFormat(log, stale.NodeId, stale.SchemaVersion, format.Level);
                    }
                    int gate = operatorOpenedGate ? MigrationRunner.ContractGateOpen : MigrationRunner.ContractGateFor(others.Select(m => m.SchemaVersion));
                    MigrationPlan plan;
                    var (connection, session) = await open(ct);
                    await using (connection)
                    await using (session)
                    {
                        // Kilitsiz okuma: uyumluluk denetimi ve uygulanabilecek adım var mı.
                        plan = await runner.PlanAsync(session, runner.LatestVersion, gate, ct);
                    }
                    if (plan.CurrentVersion > format.AppliedVersion)
                    {
                        format.Observe(plan.CurrentVersion); // başka bir düğüm uyguladı
                        MigrationLog.FormatRaised(log, format.AppliedVersion);
                        schemaChanged?.Invoke();
                    }
                    if (plan.Pending.Count == 0)
                    {
                        clearTicks = 0;
                        continue;
                    }
                    if (++clearTicks < ClearTicksBeforeContract && !operatorOpenedGate)
                    {
                        continue;
                    }
                    clearTicks = 0;
                    int before = format.AppliedVersion;
                    format.Observe(await MigrateAsync(runner, open, members, node, operatorOpenedGate, log, logWaits: false));
                    if (format.AppliedVersion > before)
                    {
                        MigrationLog.FormatRaised(log, format.AppliedVersion);
                        schemaChanged?.Invoke();
                    }
                }
                catch (SchemaIncompatibleException ex)
                {
                    MigrationLog.Incompatible(log, ex);
                    Environment.ExitCode = 1; // süreç yöneticisi bunu hata olarak görsün
                    lifetime.StopApplication();
                    return;
                }
                catch (Exception ex) when (ex is not OutOfMemoryException && !(ex is OperationCanceledException && ct.IsCancellationRequested))
                {
                    MigrationLog.WatchFailed(log, ex);
                }
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // kapanış
        }
    }

    /// <summary>Contract adımı, eski sürüm bir üye görülmeden üst üste bu kadar tur geçtikten sonra uygulanır.</summary>
    private const int ClearTicksBeforeContract = 3;
}

internal static partial class ClusterLog
{
    [LoggerMessage(EventId = 1101, Level = LogLevel.Warning,
        Message = "Node {NodeId} advertises address {Address}, which other live nodes cannot reach (another node uses it, or it is a loopback address while other nodes are remote). Set Seyir:Address to an address the other nodes can reach.")]
    public static partial void UnreachableAddress(ILogger logger, string nodeId, string address);

    [LoggerMessage(EventId = 1102, Level = LogLevel.Warning,
        Message = "The default namespace could not be registered at startup; it is registered on first use.")]
    public static partial void DefaultNamespaceNotRegistered(ILogger logger, Exception error);
}

internal static partial class ChaosLog
{
    [LoggerMessage(EventId = 1901, Level = LogLevel.Warning,
        Message = "Chaos testing is enabled (Seyir:Chaos:Enabled): the wall clock can be shifted through /seyir/chaos/clock without authentication. Never enable this in production.")]
    public static partial void Enabled(ILogger logger);

    [LoggerMessage(EventId = 1902, Level = LogLevel.Warning, Message = "Chaos: wall clock offset set to {OffsetMs} ms.")]
    public static partial void ClockShifted(ILogger logger, long offsetMs);
}

internal static partial class MigrationLog
{
    [LoggerMessage(EventId = 1001, Level = LogLevel.Warning,
        Message = "Cluster members could not be read; contract migration steps stay closed until the next start.")]
    public static partial void MembersUnreadable(ILogger logger, Exception error);

    [LoggerMessage(EventId = 1002, Level = LogLevel.Information,
        Message = "Contract migration step {Version} ({Name}) waits: the oldest live node knows schema version {Gate}. It is applied once older nodes have left.")]
    public static partial void ContractStepWaits(ILogger logger, int version, string name, int gate);

    [LoggerMessage(EventId = 1003, Level = LogLevel.Information,
        Message = "Cluster format raised to schema version {Version}: features that need every node upgraded are now available.")]
    public static partial void FormatRaised(ILogger logger, int version);

    [LoggerMessage(EventId = 1004, Level = LogLevel.Critical,
        Message = "The database moved to a schema this server does not know; stopping so a newer version takes over.")]
    public static partial void Incompatible(ILogger logger, Exception error);

    [LoggerMessage(EventId = 1005, Level = LogLevel.Warning, Message = "Schema watch failed; it is retried.")]
    public static partial void WatchFailed(ILogger logger, Exception error);

    [LoggerMessage(EventId = 1006, Level = LogLevel.Critical,
        Message = "Live node {NodeId} knows schema version {Version}, older than the cluster format {Format}: it misreads data written by newer nodes. Stop it and start a current version.")]
    public static partial void OlderMemberInNewerFormat(ILogger logger, string nodeId, int version, int format);

    [LoggerMessage(EventId = 1007, Level = LogLevel.Warning,
        Message = "Schema check after joining the cluster failed; it is retried before cells are owned.")]
    public static partial void VerifyRetry(ILogger logger, Exception error);
}

/// <summary>Batch yürütücüsünün bu düğümün SDK portuna kanalı (ilk kullanımda açılır, host kapanınca kapanır).</summary>
internal sealed class BatchChannel(int port) : IDisposable
{
    private readonly Lazy<Grpc.Net.Client.GrpcChannel> _channel = new(() => Grpc.Net.Client.GrpcChannel.ForAddress($"http://localhost:{port}"));
    private Temporalio.Api.WorkflowService.V1.WorkflowService.WorkflowServiceClient? _client;

    public Temporalio.Api.WorkflowService.V1.WorkflowService.WorkflowServiceClient Client =>
        _client ??= new Temporalio.Api.WorkflowService.V1.WorkflowService.WorkflowServiceClient(_channel.Value);

    public void Dispose()
    {
        if (_channel.IsValueCreated)
        {
            _channel.Value.Dispose();
        }
    }
}
