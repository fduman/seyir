using MongoDB.Bson;
using MongoDB.Driver;

namespace Seyir.Persistence.Mongo;

/// <summary>MongoDB adaptörünün ayarları.</summary>
public sealed record MongoStoreOptions
{
    /// <summary>Seyir koleksiyonlarının veritabanı.</summary>
    public string Database { get; init; } = "seyir";

    /// <summary>
    /// Cell başına fence şeridi sayısı. Her flow yazısı kendi şeridine (flow kimliğinin karması) epoch koşullu yazar,
    /// kira değişimi bütün şeritlere yazar. Aynı cell'in eşzamanlı yazıları ancak aynı şeride düşerse çarpışır.
    /// Artırılabilir: eksik şeritler bir sonraki kira değişiminde eklenir (o zamana kadar yeni şeritlere düşen yazılar
    /// kira kaybı görür). Bütün düğümler aynı değeri kullanmalı.
    /// </summary>
    public int FenceStripes { get; init; } = 64;
}

/// <summary>
/// Paylaşılan istemci, veritabanı, koleksiyonlar ve transaction ayarları. Bütün store'lar aynı bağlamı kullanır.
/// Okumalar birincilden ve <c>majority</c> okuma düzeyiyle yapılır (yalnızca dayanıklı commit'lerin sonucunu görür);
/// yazılar <c>w: majority, j: true</c> (journal fsync'i, PostgreSQL'deki <c>synchronous_commit=on</c> karşılığı).
/// </summary>
public sealed class MongoContext
{
    /// <summary>Dayanıklı yazı: çoğunluk + journal (Temporal MongoDB plugin'iyle aynı).</summary>
    public static readonly WriteConcern Durable = new(WriteConcern.WValue.Parse("majority"), journal: true);

    /// <summary>
    /// Eşzamansız commit karşılığı: yalnızca birincil, journal beklenmez. Mongo journal'ı sıralıdır; sonraki dayanıklı
    /// commit bunları da diske taşır, bekleyeni en geç <c>commitIntervalMs</c> (100 ms) içinde yazar.
    /// </summary>
    public static readonly WriteConcern Relaxed = new(1, journal: false);

    public MongoContext(IMongoClient client, MongoStoreOptions options)
    {
        ArgumentNullException.ThrowIfNull(client);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentOutOfRangeException.ThrowIfLessThan(options.FenceStripes, 1);
        Client = client;
        Options = options;
        Database = client.GetDatabase(options.Database, new MongoDatabaseSettings
        {
            ReadConcern = ReadConcern.Majority,
            ReadPreference = ReadPreference.Primary,
            WriteConcern = Durable,
        });
        DurableTxn = new TransactionOptions(ReadConcern.Snapshot, ReadPreference.Primary, Durable);
        RelaxedTxn = new TransactionOptions(ReadConcern.Snapshot, ReadPreference.Primary, Relaxed);
    }

    public IMongoClient Client { get; }

    public MongoStoreOptions Options { get; }

    public IMongoDatabase Database { get; }

    /// <summary>Dayanıklı transaction: <c>readConcern: snapshot</c>, <c>w: majority, j: true</c>.</summary>
    public TransactionOptions DurableTxn { get; }

    /// <summary>Eşzamansız commit karşılığı transaction (kuyruk aralığı silme, park, lane tamamlama).</summary>
    public TransactionOptions RelaxedTxn { get; }

    public IMongoCollection<BsonDocument> Collection(string name) => Database.GetCollection<BsonDocument>(name);

    public CollectionNamespace Namespace(string name) => new(Database.DatabaseNamespace, name);

    /// <summary>
    /// İstemciyi açar ve sunucunun replica set (ya da shard'lı küme) olduğunu doğrular: Mongo çok belgeli transaction'ı
    /// yalnızca orada verir. Tek başına (standalone) sunucuda açılış durur (Temporal MongoDB plugin'i de böyle yapar).
    /// </summary>
    public static async Task<MongoContext> OpenAsync(string connectionString, MongoStoreOptions options, CancellationToken ct)
    {
        var settings = MongoClientSettings.FromConnectionString(connectionString);
        settings.ReadPreference = ReadPreference.Primary;
        var client = new MongoClient(settings);
        var hello = await client.GetDatabase("admin").RunCommandAsync<BsonDocument>(new BsonDocument("hello", 1), cancellationToken: ct);
        bool replicaSet = hello.Contains("setName");
        bool router = hello.TryGetValue("msg", out var msg) && msg.IsString && msg.AsString == "isdbgrid";
        if (!replicaSet && !router)
        {
            client.Dispose();
            throw new InvalidOperationException(
                "MongoDB must be a replica set or a sharded cluster: Seyir needs multi-document transactions. " +
                "A single-node replica set is enough for development (mongod --replSet rs0, then rs.initiate()).");
        }
        return new MongoContext(client, options);
    }
}
