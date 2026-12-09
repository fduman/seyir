namespace Seyir.Architecture.Tests;

/// <summary>Kaynak kodu kuralları: derlenmiş tiplerle denetlenemeyen alışkanlıklar.</summary>
public sealed class SourceRulesTests
{
    /// <summary>
    /// Sistem kimlik üretiminde zamana göre sıralı UUIDv7 kullanır (<c>Guid.CreateVersion7</c>): veritabanı indekslerine
    /// eklemeler sağ uçta toplanır, rastgele kimliğin dağınık eklemeleri ve checkpoint sonrası tam sayfa yazımları olmaz.
    /// </summary>
    [Fact]
    public void Src_creates_time_ordered_guids()
    {
        var root = RepoRoot();
        var sep = Path.DirectorySeparatorChar;
        var offenders = Directory.EnumerateFiles(Path.Combine(root, "src"), "*.cs", SearchOption.AllDirectories)
            .Where(f => !f.Contains($"{sep}obj{sep}", StringComparison.Ordinal) && !f.Contains($"{sep}bin{sep}", StringComparison.Ordinal))
            .Where(f => File.ReadAllText(f).Contains("Guid.NewGuid(", StringComparison.Ordinal))
            .Select(f => Path.GetRelativePath(root, f))
            .ToList();
        Assert.Empty(offenders);
    }

    private static string RepoRoot()
    {
        for (var dir = new DirectoryInfo(AppContext.BaseDirectory); dir is not null; dir = dir.Parent)
        {
            if (File.Exists(Path.Combine(dir.FullName, "Seyir.slnx")))
            {
                return dir.FullName;
            }
        }
        throw new InvalidOperationException("Seyir.slnx bulunamadı");
    }
}
