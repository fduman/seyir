using Seyir.Core.Ports;

namespace Seyir.MemoryStore;

public sealed class InMemoryMembershipStore(TimeProvider? time = null) : IMembershipStore
{
    private readonly TimeProvider _time = time ?? TimeProvider.System;
    private readonly Lock _lock = new();
    private readonly Dictionary<string, MemberRecord> _members = new(StringComparer.Ordinal);

    public ValueTask<bool> HeartbeatAsync(MemberHeartbeat heartbeat, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrEmpty(heartbeat.NodeId);
        ArgumentNullException.ThrowIfNull(heartbeat.Address);
        ct.ThrowIfCancellationRequested();
        lock (_lock)
        {
            ct.ThrowIfCancellationRequested();
            var now = _time.GetUtcNow();
            if (_members.TryGetValue(heartbeat.NodeId, out var current) &&
                current.SessionStartTicks > heartbeat.SessionStartTicks && current.ExpiresAt > now)
            {
                return ValueTask.FromResult(false);
            }

            _members[heartbeat.NodeId] = new MemberRecord(
                heartbeat.NodeId, heartbeat.Address, heartbeat.SessionId, heartbeat.SessionStartTicks,
                heartbeat.SchemaVersion, now, now + heartbeat.Ttl);
            return ValueTask.FromResult(true);
        }
    }

    public ValueTask<IReadOnlyList<MemberRecord>> ListLiveAsync(CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        lock (_lock)
        {
            ct.ThrowIfCancellationRequested();
            var now = _time.GetUtcNow();
            var members = new List<MemberRecord>();
            foreach (var member in _members.Values)
            {
                if (member.ExpiresAt > now)
                {
                    members.Add(member);
                }
            }

            members.Sort((a, b) => StringComparer.Ordinal.Compare(a.NodeId, b.NodeId));
            return ValueTask.FromResult<IReadOnlyList<MemberRecord>>(members);
        }
    }

    public ValueTask LeaveAsync(string nodeId, Guid sessionId, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrEmpty(nodeId);
        ct.ThrowIfCancellationRequested();
        lock (_lock)
        {
            ct.ThrowIfCancellationRequested();
            if (_members.TryGetValue(nodeId, out var member) && member.SessionId == sessionId)
            {
                _members.Remove(nodeId);
            }

            return ValueTask.CompletedTask;
        }
    }

    public ValueTask<int> PruneAsync(TimeSpan expiredFor, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        lock (_lock)
        {
            ct.ThrowIfCancellationRequested();
            Int128 before = (Int128)_time.GetUtcNow().UtcTicks - expiredFor.Ticks;
            var expired = new List<string>();
            foreach (var member in _members.Values)
            {
                if (member.ExpiresAt.UtcTicks < before)
                {
                    expired.Add(member.NodeId);
                }
            }

            foreach (var nodeId in expired)
            {
                _members.Remove(nodeId);
            }

            return ValueTask.FromResult(expired.Count);
        }
    }
}