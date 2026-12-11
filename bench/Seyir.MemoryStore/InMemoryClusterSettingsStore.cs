using System.Collections.Concurrent;
using Seyir.Core.Ports;

namespace Seyir.MemoryStore;

/// <summary>IClusterSettingsStore'un bellek içi uygulaması: yarışta ilk yazan kazanır.</summary>
public sealed class InMemoryClusterSettingsStore : IClusterSettingsStore
{
    private readonly ConcurrentDictionary<string, string> _settings = new(StringComparer.Ordinal);

    public ValueTask<string> GetOrInitAsync(string name, string proposed, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrEmpty(name);
        ArgumentNullException.ThrowIfNull(proposed);
        ct.ThrowIfCancellationRequested();
        return ValueTask.FromResult(_settings.GetOrAdd(name, proposed));
    }

    public ValueTask<string?> GetAsync(string name, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrEmpty(name);
        ct.ThrowIfCancellationRequested();
        return ValueTask.FromResult(_settings.GetValueOrDefault(name));
    }

    public ValueTask<bool> CompareAndSetAsync(string name, string? expected, string value, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrEmpty(name);
        ArgumentNullException.ThrowIfNull(value);
        ct.ThrowIfCancellationRequested();
        return ValueTask.FromResult(expected is null ? _settings.TryAdd(name, value) : _settings.TryUpdate(name, value, expected));
    }
}
