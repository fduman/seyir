using System.Reflection;

namespace Seyir.Architecture.Tests;

/// <summary>Katman kuralları: çekirdek altyapıya bağlı değildir; bağımlılıklar yalnızca içe doğru akar.</summary>
public sealed class LayerRulesTests
{
    private static readonly Assembly Core = typeof(Seyir.Core.Epoch).Assembly;
    private static readonly Assembly Persistence = typeof(Seyir.Persistence.MigrationRunner).Assembly;
    private static readonly Assembly Cluster = typeof(Seyir.Cluster.Membership.CellRing).Assembly;
    private static readonly Assembly Features = typeof(Seyir.Features.Node.SeyirNode).Assembly;
    private static readonly Assembly Observability = typeof(Seyir.Observability.SeyirMetrics).Assembly;
    private static readonly Assembly Sqlite = typeof(Seyir.Persistence.Sqlite.SqliteDatabase).Assembly;
    private static readonly Assembly Postgres = typeof(Seyir.Persistence.Postgres.PostgresFlowStore).Assembly;
    private static readonly Assembly Mongo = typeof(Seyir.Persistence.Mongo.MongoContext).Assembly;
    private static readonly Assembly Server = typeof(Seyir.Server.SeyirHost).Assembly;

    private static readonly string[] Infrastructure =
        ["Npgsql", "Microsoft.Data.Sqlite", "MongoDB", "Microsoft.AspNetCore", "Grpc", "Microsoft.Extensions.Hosting", "Microsoft.Extensions.Logging", "OpenTelemetry"];

    private static readonly string[] Databases = ["Npgsql", "Microsoft.Data.Sqlite", "MongoDB", "Seyir.Persistence"];

    [Fact]
    public void Core_has_no_infrastructure_dependencies()
    {
        AssertNoReference(Core, Infrastructure);
        // Derleyici kullanılmayan referansları metadata'ya yazmaz; bu yüzden "en fazla Protocol" kontrol edilir.
        Assert.All(SeyirReferences(Core), name => Assert.Equal("Seyir.Protocol", name));
    }

    [Fact]
    public void Persistence_abstractions_do_not_know_a_database()
    {
        AssertNoReference(Persistence, Infrastructure);
    }

    [Fact]
    public void Cluster_does_not_know_a_database_or_host()
    {
        AssertNoReference(Cluster, Infrastructure);
    }

    [Fact]
    public void Features_reach_storage_only_through_core_ports()
    {
        // Uç noktalar ve düğüm store portlarını kullanır; adapter seçimi composition root'un (Server) işidir.
        AssertNoReference(Features, Databases);
        AssertNoReference(Features, ["OpenTelemetry", "Seyir.Observability", "Seyir.Server"]);
    }

    [Fact]
    public void Server_does_not_ship_test_stores()
    {
        // Bellek deposu yalnızca bench/Seyir.MemoryServer'dan StoreRegistration ile verilir; üretim ikilisi onu içermez.
        AssertNoReference(Server, ["Seyir.MemoryStore", "Seyir.MemoryServer", "Seyir.Testing"]);
    }

    [Fact]
    public void Node_types_do_not_depend_on_the_transport()
    {
        // Düğüm gRPC bilmez: taşıma hataları uç noktada çevrilir (NodeUnavailableException -> Unavailable).
        foreach (var type in Features.GetTypes().Where(t => t.Namespace == "Seyir.Features.Node"))
        {
            var members = type.GetFields(BindingFlags.Instance | BindingFlags.Static | BindingFlags.Public | BindingFlags.NonPublic).Select(f => f.FieldType)
                .Concat(type.GetMethods(BindingFlags.Instance | BindingFlags.Static | BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.DeclaredOnly)
                    .SelectMany(m => m.GetParameters().Select(p => p.ParameterType).Append(m.ReturnType)));
            Assert.DoesNotContain(members, t => t.Namespace?.StartsWith("Grpc", StringComparison.Ordinal) == true);
        }
    }

    [Fact]
    public void Observability_does_not_know_storage_or_transport()
    {
        AssertNoReference(Observability, [.. Databases, "Grpc", "Seyir.Features"]);
    }

    [Fact]
    public void Persistence_adapters_do_not_know_features_or_transport()
    {
        string[] forbidden = ["Grpc", "Microsoft.AspNetCore", "Seyir.Features", "Seyir.Server"];
        AssertNoReference(Sqlite, forbidden);
        AssertNoReference(Postgres, forbidden);
        AssertNoReference(Mongo, forbidden);
    }

    private static string[] SeyirReferences(Assembly assembly) =>
        assembly.GetReferencedAssemblies()
            .Select(a => a.Name!)
            .Where(n => n.StartsWith("Seyir.", StringComparison.Ordinal))
            .Order(StringComparer.Ordinal)
            .ToArray();

    private static void AssertNoReference(Assembly assembly, string[] forbiddenPrefixes)
    {
        foreach (var reference in assembly.GetReferencedAssemblies())
        {
            foreach (string prefix in forbiddenPrefixes)
            {
                Assert.False(reference.Name!.StartsWith(prefix, StringComparison.Ordinal),
                    $"{assembly.GetName().Name} must not reference {reference.Name}.");
            }
        }
    }
}
