using Seyir.Core;
using Seyir.Core.Ports;

namespace Seyir.Testing;

/// <summary>Deterministik testler için bellek içi kira store'u. Sözleşme paketinden de geçer.</summary>
public sealed class InMemoryCellLeaseStore : ICellLeaseStore
{
    private readonly Dictionary<CellId, CellLease> _rows = [];
    private readonly Lock _lock = new();

    public Epoch EpochOf(CellId cell)
    {
        lock (_lock)
        {
            return _rows[cell].Epoch;
        }
    }

    public ValueTask<CellLease> GetOrCreateAsync(CellId cell, Func<Blob> initialState, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(initialState);
        lock (_lock)
        {
            if (!_rows.TryGetValue(cell, out var lease))
            {
                lease = new CellLease(cell, new Epoch(0), initialState());
                _rows[cell] = lease;
            }
            return ValueTask.FromResult(lease);
        }
    }

    public ValueTask<LeaseResult> UpdateAsync(CellId cell, Epoch expected, Epoch next, Blob state, CancellationToken ct)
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
            _rows[cell] = row with { Epoch = next, State = state };
            return ValueTask.FromResult(LeaseResult.Held(next));
        }
    }

    public ValueTask<LeaseResult> AssertLeaseAsync(CellId cell, Epoch expected, CancellationToken ct)
    {
        lock (_lock)
        {
            if (!_rows.TryGetValue(cell, out var row))
            {
                return ValueTask.FromResult(LeaseResult.Lost(new Epoch(-1)));
            }
            return ValueTask.FromResult(row.Epoch == expected ? LeaseResult.Held(expected) : LeaseResult.Lost(row.Epoch));
        }
    }
}
