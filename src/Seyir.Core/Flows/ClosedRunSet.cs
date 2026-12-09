namespace Seyir.Core.Flows;

/// <summary>
/// Önbellekten atılan kapanmış run'ların en son <c>capacity</c> tanesinin kimlikleri (halka ve küme; en eskisi düşer). Bir
/// RunId tek bir run'a aittir ve kapanmış run aynı kimlikle yeniden açılmaz: listede olmak "kapanmış" demektir; listede
/// olmamak hiçbir şey söylemez. Yalnızca bir hızlandırma: düğüm ya da sahip değişince boş başlar.
/// </summary>
/// <remarks>Eşzamanlılık: çağıran kilitler (<c>FlowEngine</c>'in sözlük kilidi).</remarks>
internal sealed class ClosedRunSet(int capacity)
{
    private readonly Guid[] _ring = new Guid[Math.Max(0, capacity)];
    private readonly HashSet<Guid> _set = [];
    private int _next;

    public int Count => _set.Count;

    public void Add(Guid runId)
    {
        if (_ring.Length == 0 || !_set.Add(runId))
        {
            return;
        }
        if (_set.Count > _ring.Length)
        {
            _set.Remove(_ring[_next]); // en eskisi
        }
        _ring[_next] = runId;
        _next = (_next + 1) % _ring.Length;
    }

    public bool Contains(Guid runId) => _set.Contains(runId);
}
