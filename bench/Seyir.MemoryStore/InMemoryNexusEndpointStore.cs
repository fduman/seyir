using Seyir.Core.Ports;

namespace Seyir.MemoryStore;

/// <summary>Bellek içi INexusEndpointStore; tek kilit.</summary>
public sealed class InMemoryNexusEndpointStore : INexusEndpointStore
{
    private readonly Lock _sync = new();
    private readonly Dictionary<Guid, NexusEndpointRow> _rows = [];
    private long _version;

    public ValueTask<long> GetVersionAsync(CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        lock (_sync)
        {
            return ValueTask.FromResult(_version);
        }
    }

    public ValueTask<NexusEndpointTable> ListAsync(CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        lock (_sync)
        {
            return ValueTask.FromResult(new NexusEndpointTable(_version, [.. _rows.Values.OrderBy(r => r.Id)]));
        }
    }

    public ValueTask<NexusEndpointWrite> CreateAsync(Guid id, string name, Blob data, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrEmpty(name);
        ct.ThrowIfCancellationRequested();
        lock (_sync)
        {
            if (NameTaken(id, name))
            {
                return ValueTask.FromResult(new NexusEndpointWrite(NexusEndpointWriteOutcome.NameTaken, 0));
            }
            _rows.Add(id, new NexusEndpointRow(id, name, 1, data));
            _version++;
            return ValueTask.FromResult(new NexusEndpointWrite(NexusEndpointWriteOutcome.Saved, 1));
        }
    }

    public ValueTask<NexusEndpointWrite> UpdateAsync(Guid id, long expectedVersion, string name, Blob data, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrEmpty(name);
        ct.ThrowIfCancellationRequested();
        lock (_sync)
        {
            if (!_rows.TryGetValue(id, out var current))
            {
                return ValueTask.FromResult(new NexusEndpointWrite(NexusEndpointWriteOutcome.NotFound, 0));
            }
            if (current.Version != expectedVersion)
            {
                return ValueTask.FromResult(new NexusEndpointWrite(NexusEndpointWriteOutcome.VersionMismatch, current.Version));
            }
            if (NameTaken(id, name))
            {
                return ValueTask.FromResult(new NexusEndpointWrite(NexusEndpointWriteOutcome.NameTaken, current.Version));
            }
            _rows[id] = new NexusEndpointRow(id, name, current.Version + 1, data);
            _version++;
            return ValueTask.FromResult(new NexusEndpointWrite(NexusEndpointWriteOutcome.Saved, current.Version + 1));
        }
    }

    public ValueTask<bool> DeleteAsync(Guid id, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        lock (_sync)
        {
            bool removed = _rows.Remove(id);
            _version += removed ? 1 : 0;
            return ValueTask.FromResult(removed);
        }
    }

    private bool NameTaken(Guid id, string name) => _rows.Values.Any(r => r.Name == name && r.Id != id);
}
