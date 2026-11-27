using System.Reflection;
using System.Security.Cryptography;
using System.Text;

namespace Seyir.Persistence;

/// <summary>
/// Bir adapter assembly'sine gömülü <c>Schema/NNNN_ad.sql</c> dosyalarından migration adımları üretir.
/// Dosya adı kuralları: <c>NNNN</c> sürüm, <c>contract_</c> ile başlayan ad contract adımı,
/// <c>_notx</c> ile biten ad transaction dışında çalışır (ör. PostgreSQL <c>CREATE INDEX CONCURRENTLY</c>).
/// </summary>
public static class EmbeddedSqlSteps
{
    public static IReadOnlyList<SqlStep> Load(Assembly assembly)
    {
        ArgumentNullException.ThrowIfNull(assembly);
        return assembly.GetManifestResourceNames()
            .Where(n => n.Contains(".Schema.", StringComparison.Ordinal) && n.EndsWith(".sql", StringComparison.Ordinal))
            .Select(n => SqlStep.FromResource(assembly, n))
            .OrderBy(s => s.Version)
            .ToArray();
    }
}

/// <summary>Bir .sql dosyasından gelen migration adımı. Uygulama işi veritabanına özel oturuma bırakılır.</summary>
public sealed class SqlStep : ISchemaStep
{
    private SqlStep(int version, string name, string sql)
    {
        if (name.EndsWith("_notx", StringComparison.Ordinal) && CountStatements(sql) != 1)
        {
            throw new InvalidOperationException(
                $"Schema step {version:D4}_{name}: a _notx step must contain exactly one statement.");
        }
        Version = version;
        Name = name;
        Sql = sql;
        Checksum = Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(sql)));
    }

    public int Version { get; }
    public string Name { get; }
    public string Sql { get; }
    public string Checksum { get; }
    public MigrationPhase Phase => Name.StartsWith("contract_", StringComparison.Ordinal) ? MigrationPhase.Contract : MigrationPhase.Expand;
    public bool Transactional => !Name.EndsWith("_notx", StringComparison.Ordinal);

    public ValueTask ApplyAsync(ISchemaSession session, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(session);
        if (session is not ISqlSchemaSession sql)
        {
            throw new InvalidOperationException($"{session.GetType().Name} cannot run SQL steps.");
        }
        return sql.ExecuteAsync(this, ct);
    }

    /// <summary>Testler ve kod içi adımlar için.</summary>
    public static SqlStep Create(int version, string name, string sql) => new(version, name, sql);

    /// <summary>Kaba ifade sayımı: yorum satırları atlanır, noktalı virgülle biten boş olmayan parçalar sayılır.</summary>
    private static int CountStatements(string sql)
    {
        var lines = sql.Split('\n').Where(l => !l.TrimStart().StartsWith("--", StringComparison.Ordinal));
        return string.Join('\n', lines).Split(';').Count(part => !string.IsNullOrWhiteSpace(part));
    }

    internal static SqlStep FromResource(Assembly assembly, string resource)
    {
        // Kaynak adı: <Assembly>.Schema.0001_cells_and_queues.sql
        string file = resource[(resource.IndexOf(".Schema.", StringComparison.Ordinal) + ".Schema.".Length)..];
        int version = int.Parse(file.AsSpan(0, 4), System.Globalization.CultureInfo.InvariantCulture);
        string name = file[5..^4];

        using var stream = assembly.GetManifestResourceStream(resource)
            ?? throw new InvalidOperationException($"Missing schema resource {resource}.");
        using var reader = new StreamReader(stream);
        return new SqlStep(version, name, reader.ReadToEnd());
    }
}

/// <summary>SQL adımlarını çalıştırabilen migration oturumu.</summary>
public interface ISqlSchemaSession : ISchemaSession
{
    ValueTask ExecuteAsync(SqlStep step, CancellationToken ct);
}
