using Seyir.Core;
using Seyir.Core.Ports;

namespace Seyir.Testing;

/// <summary>Bir sonraki çağrıda enjekte edilecek hata.</summary>
public enum Fault
{
    None,
    /// <summary>Yazı veritabanına ulaşmadan bağlantı koptu: hiçbir şey yazılmadı, sonuç bilinmiyor.</summary>
    LostBeforeCommit,
    /// <summary>Yazı commit edildi ama cevap kayboldu: yazılmış olduğu halde sonuç bilinmiyor.</summary>
    LostAfterCommit,
}

/// <summary>
/// Gerçek bir store'u sarar ve <see cref="ICellLeaseStore.UpdateAsync"/> çağrılarına belirsiz commit enjekte eder.
/// Mongo plugin'indeki dersin testi: belirsiz commit asla "kira kaybı" ya da koşul hatası olarak raporlanmamalı.
/// <see cref="BeforeProbe"/>: belirsiz hatadan sonra, sonucu çözmek için yapılan okumadan önce çalışır
/// (ör. arada başka bir düğümün devralmasını taklit etmek için).
/// </summary>
public sealed class FaultInjectingCellLeaseStore(ICellLeaseStore inner) : ICellLeaseStore
{
    private readonly Queue<Fault> _faults = new();
    private bool _faulted;

    public Action? BeforeProbe { get; set; }

    public void InjectNext(params Fault[] faults)
    {
        ArgumentNullException.ThrowIfNull(faults);
        foreach (var fault in faults)
        {
            _faults.Enqueue(fault);
        }
    }

    public ValueTask<CellLease> GetOrCreateAsync(CellId cell, Func<Blob> initialState, CancellationToken ct) =>
        inner.GetOrCreateAsync(cell, initialState, ct);

    public async ValueTask<LeaseResult> UpdateAsync(CellId cell, Epoch expected, Epoch nextEpoch, Guid owner, Blob state, CancellationToken ct)
    {
        var fault = _faults.Count > 0 ? _faults.Dequeue() : Fault.None;
        switch (fault)
        {
            case Fault.LostBeforeCommit:
                _faulted = true;
                throw new CommitOutcomeUnknownException("injected: lost before commit", new TimeoutException());
            case Fault.LostAfterCommit:
                await inner.UpdateAsync(cell, expected, nextEpoch, owner, state, ct);
                _faulted = true;
                throw new CommitOutcomeUnknownException("injected: lost after commit", new TimeoutException());
            default:
                return await inner.UpdateAsync(cell, expected, nextEpoch, owner, state, ct);
        }
    }

    public ValueTask<LeaseResult> AssertLeaseAsync(CellId cell, Epoch expected, Guid owner, CancellationToken ct)
    {
        if (_faulted)
        {
            _faulted = false;
            BeforeProbe?.Invoke();
        }
        return inner.AssertLeaseAsync(cell, expected, owner, ct);
    }
}
