namespace Seyir.Features.Node;

/// <summary>
/// Kümenin biçim düzeyi: veritabanına uygulanmış en yüksek şema adımı. Contract adımları ancak bütün canlı düğümler
/// onları bildiğinde uygulanır ve uygulandıktan sonra eski sürüm düğümler açılmaz; bu yüzden düzey bir kez yükselince
/// geri düşmez (Temporal'ın "bütün hostlar yükseltilince açın" bayraklarının kendiliğinden işleyen karşılığı).
/// Kalıcı verisini eski düğümlerin yanlış okuyacağı özellikler düzey gelene kadar reddedilir.
/// </summary>
public sealed class ClusterFormat
{
    /// <summary>Faz 3 biçimi (şema adımı 5): reset'in journal ataları ve ilk turn gecikmesi alarmı.</summary>
    public const int Faz3 = 5;

    private int _applied;

    /// <summary>Bilinen en yüksek uygulanmış şema sürümü.</summary>
    public int AppliedVersion => Volatile.Read(ref _applied);

    public bool Supports(int level) => AppliedVersion >= level;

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
