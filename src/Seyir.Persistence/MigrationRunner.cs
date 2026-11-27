namespace Seyir.Persistence;

/// <summary>
/// Tek bir şema adımı. Sürümler 1'den başlar ve boşluksuz artar. Adımlar idempotent yazılır
/// (IF NOT EXISTS, MERGE, koşullu index), yarıda kalan bir migration aynı komutla güvenle tekrar çalıştırılabilir.
/// </summary>
public interface ISchemaStep
{
    int Version { get; }
    string Name { get; }
    MigrationPhase Phase { get; }

    /// <summary>Adım içeriğinin özeti. Uygulanmış bir adımın içeriği sonradan değişirse sunucu başlamaz.</summary>
    string Checksum { get; }

    /// <summary>false: transaction dışında çalışmalı (ör. PostgreSQL CREATE INDEX CONCURRENTLY).</summary>
    bool Transactional { get; }

    ValueTask ApplyAsync(ISchemaSession session, CancellationToken ct);
}

/// <summary>
/// Expand: eski kodun da çalışabildiği eklemeler. Contract: yalnızca küme sürüm kapısı açıldıktan
/// (bütün düğümler yeni sürümde) sonra uygulanan kaldırmalar.
/// </summary>
public enum MigrationPhase : byte
{
    Expand = 1,
    Contract = 2,
}

/// <summary>Veritabanına özel oturum. Commit edilmeden kapatılırsa yapılanlar geri alınır.</summary>
public interface ISchemaSession : IAsyncDisposable
{
    /// <summary>Aynı anda tek bir migration çalışsın diye küme çapında kilit alır.</summary>
    ValueTask AcquireLockAsync(CancellationToken ct);

    /// <summary>Uygulanmış adımlar: sürüm → (checksum, faz). Faz kaydedilir ki eski bir sunucu, bilmediği adımların
    /// yalnızca expand olup olmadığını anlayabilsin.</summary>
    ValueTask<IReadOnlyDictionary<int, AppliedStep>> GetAppliedAsync(CancellationToken ct);

    ValueTask RecordAppliedAsync(ISchemaStep step, TimeSpan duration, CancellationToken ct);

    ValueTask CommitAsync(CancellationToken ct);
}

public readonly record struct AppliedStep(string Checksum, MigrationPhase Phase);

public sealed record MigrationPlan(IReadOnlyList<ISchemaStep> Pending, int CurrentVersion, int TargetVersion, ISchemaStep? BlockedBy);

/// <summary>Veritabanı sunucunun güvenle çalışamayacağı bir durumda.</summary>
public sealed class SchemaIncompatibleException(string message) : Exception(message);

/// <summary>
/// Sürüm atlayan migration: veritabanı hangi desteklenen sürümde olursa olsun eksik adımları sırayla uygular;
/// ara sürümlere tek tek yükseltme gerekmez. Korumalar:
/// - Uygulanmış bir adımın checksum'ı değişmişse başlamaz.
/// - Veritabanında sunucunun bilmediği adımlar varsa: hepsi expand ise başlar (kademeli yükseltmede yeni düğüm
///   şemayı genişletmiştir, eski kod çalışmaya devam eder); içlerinde contract varsa başlamaz.
/// - Geçmişte delik ya da geçersiz sürüm varsa başlamaz.
/// - Küme sürüm kapısı kapalıyken ilk contract adımında durur; ondan sonraki adımlar da bekler (sıra bozulmaz).
/// </summary>
public sealed class MigrationRunner(IReadOnlyList<ISchemaStep> steps, TimeProvider time)
{
    private readonly ISchemaStep[] _steps = Validate(steps);

    public int LatestVersion => _steps.Length == 0 ? 0 : _steps[^1].Version;

    public async ValueTask<MigrationPlan> PlanAsync(ISchemaSession session, int targetVersion, bool contractGateOpen, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(session);
        var applied = await session.GetAppliedAsync(ct);
        int current = CheckCompatibility(applied);

        var pending = new List<ISchemaStep>();
        ISchemaStep? blockedBy = null;
        foreach (var step in _steps)
        {
            if (step.Version > targetVersion)
            {
                break;
            }
            if (applied.ContainsKey(step.Version))
            {
                continue;
            }
            if (step.Phase == MigrationPhase.Contract && !contractGateOpen)
            {
                blockedBy = step;
                break;
            }
            pending.Add(step);
        }
        return new MigrationPlan(pending, current, targetVersion, blockedBy);
    }

    public async ValueTask<MigrationPlan> MigrateAsync(ISchemaSession session, int targetVersion, bool contractGateOpen, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(session);
        await session.AcquireLockAsync(ct);
        var plan = await PlanAsync(session, targetVersion, contractGateOpen, ct);
        foreach (var step in plan.Pending)
        {
            long started = time.GetTimestamp();
            await step.ApplyAsync(session, ct);
            await session.RecordAppliedAsync(step, time.GetElapsedTime(started), ct);
        }
        await session.CommitAsync(ct);
        return plan;
    }

    private int CheckCompatibility(IReadOnlyDictionary<int, AppliedStep> applied)
    {
        int current = 0;
        foreach (var (version, step) in applied)
        {
            if (version <= 0)
            {
                throw new SchemaIncompatibleException($"Schema history contains invalid version {version}. Refusing to start.");
            }
            current = Math.Max(current, version);
            if (version > LatestVersion)
            {
                if (step.Phase == MigrationPhase.Contract)
                {
                    throw new SchemaIncompatibleException(
                        $"Database has contract step {version} that this server ({LatestVersion}) does not know. Refusing to start.");
                }
                continue; // yeni bir sunucunun expand adımı: eski kod bu şemada çalışabilir
            }
            var known = _steps[version - 1];
            if (!string.Equals(known.Checksum, step.Checksum, StringComparison.Ordinal))
            {
                throw new SchemaIncompatibleException(
                    $"Applied schema step {version} ({known.Name}) has changed since it was applied. Refusing to start.");
            }
        }
        for (int v = 1; v <= current; v++)
        {
            if (!applied.ContainsKey(v))
            {
                throw new SchemaIncompatibleException($"Schema history has a gap at version {v}. Refusing to start.");
            }
        }
        return current;
    }

    private static ISchemaStep[] Validate(IReadOnlyList<ISchemaStep> steps)
    {
        var ordered = steps.OrderBy(s => s.Version).ToArray();
        for (int i = 0; i < ordered.Length; i++)
        {
            if (ordered[i].Version != i + 1)
            {
                throw new InvalidOperationException(
                    $"Schema steps must be contiguous from 1; found version {ordered[i].Version} at position {i + 1}.");
            }
        }
        return ordered;
    }
}
