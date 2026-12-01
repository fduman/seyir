namespace Seyir.Features.Node;

/// <summary>
/// Kümenin biçim düzeyi: veritabanına uygulanmış en yüksek şema adımı. Contract adımları ancak bütün canlı düğümler
/// onları bildiğinde uygulanır ve uygulandıktan sonra eski sürüm düğümler açılmaz; bu yüzden düzey bir kez yükselince
/// geri düşmez (Temporal'ın "bütün hostlar yükseltilince açın" bayraklarının kendiliğinden işleyen karşılığı).
/// Kalıcı verisini eski düğümlerin yanlış okuyacağı özellikler düzey gelene kadar reddedilir. Biçim düzeyi
/// (<see cref="Level"/>) yalnızca contract adımlarıyla yükselir: expand adımları eski düğümler canlıyken de uygulanır
/// ve uyumluluğu değiştirmez.
/// </summary>
/// <param name="contractVersions">Contract adımlarının sürümleri; verilmezse her sürüm bir biçim düzeyidir.</param>
public sealed class ClusterFormat(IEnumerable<int>? contractVersions = null)
{
    private readonly int[]? _contracts = contractVersions?.Order().ToArray();

    /// <summary>Faz 3 biçimi (şema adımı 5): reset'in journal ataları ve ilk turn gecikmesi alarmı.</summary>
    public const int Faz3 = 5;

    /// <summary>Faz 4 biçimi (şema adımı 7): bütün düğümler catalog görevi üretir; cell'ler görünürlüğe bir kez taranır.</summary>
    public const int Faz4 = 7;

    /// <summary>Namespace tablosunun şema adımı (expand): kayıt zorunluluğu Faz 4 biçimi ve bu tabloyla gelir.</summary>
    public const int NamespacesSchema = 10;

    private int _applied;

    /// <summary>Bilinen en yüksek uygulanmış şema sürümü.</summary>
    public int AppliedVersion => Volatile.Read(ref _applied);

    /// <summary>Uygulanmış en yüksek contract adımı: eski sürüm düğümlerin artık açılamadığı biçim.</summary>
    public int Level
    {
        get
        {
            int applied = AppliedVersion;
            if (_contracts is null)
            {
                return applied;
            }
            int level = 0;
            foreach (int v in _contracts)
            {
                if (v <= applied)
                {
                    level = v;
                }
            }
            return level;
        }
    }

    public bool Supports(int level) => Level >= level;

    /// <summary>Uygulanmış sürümü bildirir; yalnızca yükselir.</summary>
    public void Observe(int appliedVersion)
    {
        int current = Volatile.Read(ref _applied);
        while (appliedVersion > current)
        {
            int seen = Interlocked.CompareExchange(ref _applied, appliedVersion, current);
            if (seen == current)
            {
                return;
            }
            current = seen;
        }
    }
}
