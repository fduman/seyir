using System.Reflection;

namespace Seyir.Architecture.Tests;

/// <summary>Katman kuralları: çekirdek altyapıya bağlı değildir; bağımlılıklar yalnızca içe doğru akar.</summary>
public sealed class LayerRulesTests
{
    private static readonly Assembly Core = typeof(Seyir.Core.Epoch).Assembly;
    private static readonly Assembly Persistence = typeof(Seyir.Persistence.MigrationRunner).Assembly;
    private static readonly Assembly Cluster = typeof(Seyir.Cluster.Membership.CellRing).Assembly;

    private static readonly string[] Infrastructure =
        ["Npgsql", "Microsoft.Data.Sqlite", "Microsoft.AspNetCore", "Grpc.AspNetCore", "Microsoft.Extensions.Hosting", "OpenTelemetry"];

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
