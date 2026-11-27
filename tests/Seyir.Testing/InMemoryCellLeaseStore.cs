using Seyir.Core;
using Seyir.Core.Ports;

namespace Seyir.Testing;

/// <summary>Deterministik testler için bellek içi kira store'u. Gerçek adapter'larla aynı sözleşme paketinden geçer.</summary>
public sealed class InMemoryCellLeaseStore : ICellLeaseStore
{
    private readonly Dictionary<CellId, CellLease> _rows = [];
    private readonly Lock _lock = new();

    public CellLease Row(CellId cell)
    {
        lock (_lock)
        {
            return _rows[cell];
        }
    }

    /// <summary>Başka bir düğümün devralmasını taklit eder (test yardımcısı).</summary>
    public void ForceTakeover(CellId cell, Epoch epoch, Guid owner)
    {
        lock (_lock)
        {
            _rows[cell] = _rows[cell] with { Epoch = epoch, Owner = owner };
        }
    }

    public ValueTask<CellLease> GetOrCreateAsync(CellId cell, Func<Blob> initialState, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(initialState);
        lock (_lock)
        {
            if (!_rows.TryGetValue(cell, out var lease))
            {
                lease = new CellLease(cell, new Epoch(0), Guid.Empty, initialState());
                _rows[cell] = lease;
            }
            return ValueTask.FromResult(lease);
        }
    }

    public ValueTask<LeaseResult> UpdateAsync(CellId cell, Epoch expected, Epoch nextEpoch, Guid owner, Blob state, CancellationToken ct)
    {
        lock (_lock)
        {
            if (!_rows.TryGetValue(cell, out var row))
            {
                return ValueTask.FromResult(LeaseResult.Lost(new Epoch(-1)));
            }
            if (row.Epoch != expected)
            {
                return ValueTask.FromResult(LeaseResult.Lost(row.Epoch));
            }
            _rows[cell] = row with { Epoch = nextEpoch, Owner = owner, State = state };
            return ValueTask.FromResult(LeaseResult.Held(nextEpoch));
        }
    }

    public ValueTask<LeaseResult> AssertLeaseAsync(CellId cell, Epoch expected, Guid owner, CancellationToken ct)
    {
        lock (_lock)
        {
            if (!_rows.TryGetValue(cell, out var row))
            {
                return ValueTask.FromResult(LeaseResult.Lost(new Epoch(-1)));
            }
            return ValueTask.FromResult(row.Epoch == expected && row.Owner == owner
                ? LeaseResult.Held(expected)
                : LeaseResult.Lost(row.Epoch));
        }
    }
}
