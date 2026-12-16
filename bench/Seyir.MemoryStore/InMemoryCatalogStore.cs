using System.Collections.Concurrent;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Seyir.Core;
using Seyir.Core.Ports;
using Seyir.Core.Visibility;

namespace Seyir.MemoryStore;

/// <summary>
/// Yük testleri için eşzamanlı, geçici görünürlük ve namespace deposu. Sıcak yoldaki görünürlük satırları
/// (<see cref="UpsertAsync"/>, <see cref="DeleteExecutionAsync"/>) kilitsiz bir sözlükte satır başına atomik güncellenir;
/// alias, scrub ve namespace verisi tek kilitte kalır.
/// </summary>
public sealed class InMemoryCatalogStore(TimeProvider? time = null) : ICatalogStore
{
    private readonly TimeProvider _time = time ?? TimeProvider.System;
    private readonly Lock _gate = new();
    private readonly ConcurrentDictionary<(RealmId Realm, Guid RunId), CatalogEntry> _entries = new();
    private readonly Dictionary<(RealmId Realm, string Name), SearchAttributeAlias> _aliases = [];
    private readonly Dictionary<(RealmId Realm, string Column), SearchAttributeScrub> _scrubs = [];
    private readonly Dictionary<RealmId, NamespaceRecord> _namespaces = [];
    private readonly HashSet<(RealmId Realm, CellId Cell)> _purgedCells = [];

    public ValueTask UpsertAsync(CatalogEntry entry, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(entry);
        ct.ThrowIfCancellationRequested();
        var key = (entry.Realm, entry.RunId);
        var copy = entry with { Info = Copy(entry.Info) };
        while (true)
        {
            if (!_entries.TryGetValue(key, out var old))
            {
                if (_entries.TryAdd(key, copy)) { break; }
            }
            else if (entry.Version < old.Version || _entries.TryUpdate(key, copy, old)) { break; }
        }
        return ValueTask.CompletedTask;
    }

    public ValueTask DeleteExecutionAsync(RealmId realm, Guid runId, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        _entries.TryRemove((realm, runId), out _);
        return ValueTask.CompletedTask;
    }

    public ValueTask<CatalogPage> ListAsync(CatalogListRequest request, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentOutOfRangeException.ThrowIfLessThan(request.PageSize, 1);
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            var rows = _entries.Values.Where(e => e.Realm == request.Realm && Matches(e, request.Filter))
                .Where(e => request.After is not { } cursor || CompareCursor(e, cursor) < 0)
                .OrderByDescending(e => e.CloseTime is null)
                .ThenByDescending(e => e.CloseTime is { } close ? Micros(close) : 0)
                .ThenByDescending(e => Micros(e.StartTime))
                .ThenByDescending(e => e.RunId)
                .Take((int)Math.Min((long)request.PageSize + 1, int.MaxValue)).ToList();
            bool more = rows.Count > request.PageSize;
            if (more) { rows.RemoveAt(rows.Count - 1); }
            var last = rows.LastOrDefault();
            CatalogCursor? next = more && last is not null
                ? new CatalogCursor(last.CloseTime is { } c ? FromMicros(Micros(c)) : null, FromMicros(Micros(last.StartTime)), last.RunId)
                : null;
            return ValueTask.FromResult(new CatalogPage(rows.Select(e => Copy(e.Info)).ToArray(), next));
        }
    }

    public ValueTask<CatalogCount> CountAsync(CatalogCountRequest request, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(request);
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            var rows = _entries.Values.Where(e => e.Realm == request.Realm && Matches(e, request.Filter)).ToList();
            if (request.GroupBy is null) { return ValueTask.FromResult(new CatalogCount(rows.Count, [])); }
            var groups = rows.GroupBy(e => ColumnValue(e, request.GroupBy))
                .OrderBy(g => g.Key, Comparer<object?>.Create(CompareNullable))
                .Select(g => new CatalogGroup(g.Key, g.LongCount())).ToArray();
            return ValueTask.FromResult(new CatalogCount(rows.Count, groups));
        }
    }

    public ValueTask<IReadOnlyList<SearchAttributeAlias>> ListSearchAttributesAsync(RealmId realm, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            return ValueTask.FromResult<IReadOnlyList<SearchAttributeAlias>>(_aliases.Where(p => p.Key.Realm == realm)
                .Select(p => p.Value).OrderBy(a => a.Name, StringComparer.Ordinal).ToArray());
        }
    }

    public ValueTask<bool> AddSearchAttributesAsync(RealmId realm, IReadOnlyList<SearchAttributeAlias> aliases, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(aliases);
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            var names = _aliases.Where(p => p.Key.Realm == realm).Select(p => p.Value.Name).ToHashSet(StringComparer.Ordinal);
            var columns = _aliases.Where(p => p.Key.Realm == realm).Select(p => p.Value.Column).ToHashSet(StringComparer.Ordinal);
            foreach (var alias in aliases)
            {
                if (!names.Add(alias.Name) || !columns.Add(alias.Column)) { return ValueTask.FromResult(false); }
            }
            foreach (var alias in aliases)
            {
                _aliases.Add((realm, alias.Name), alias);
                _scrubs.Remove((realm, alias.Column));
            }
            return ValueTask.FromResult(true);
        }
    }

    public ValueTask RemoveSearchAttributesAsync(RealmId realm, IReadOnlyCollection<string> names, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(names);
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            foreach (string name in names)
            {
                if (_aliases.Remove((realm, name), out var alias))
                {
                    _scrubs[(realm, alias.Column)] = new SearchAttributeScrub(realm, alias.Column, alias.Name, alias.Type, _time.GetUtcNow());
                }
            }
        }
        return ValueTask.CompletedTask;
    }

    public ValueTask<IReadOnlyList<SearchAttributeScrub>> ListSearchAttributeScrubsAsync(CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            return ValueTask.FromResult<IReadOnlyList<SearchAttributeScrub>>(_scrubs.Values.OrderBy(s => s.RemovedAt).ToArray());
        }
    }

    public ValueTask<int> ScrubSearchAttributeColumnAsync(RealmId realm, string column, int limit, TimeSpan settle, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        if (!VisibilityQueries.PreallocatedColumns.ContainsKey(column))
        {
            throw new ArgumentException($"Unknown search attribute column '{column}'.", nameof(column));
        }
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            if (!_scrubs.TryGetValue((realm, column), out var scrub)) { return ValueTask.FromResult(0); }
            int count = 0;
            foreach (var key in _entries.Keys.Where(k => k.Realm == realm).ToArray())
            {
                if (ScrubEntry(key, column) && ++count == limit) { break; }
            }
            if (count < limit && scrub.RemovedAt <= _time.GetUtcNow() - settle) { _scrubs.Remove((realm, column)); }
            return ValueTask.FromResult(count);
        }
    }

    public ValueTask<IReadOnlyList<NamespaceRecord>> ListNamespacesAsync(CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        lock (_gate) { return ValueTask.FromResult<IReadOnlyList<NamespaceRecord>>(_namespaces.Values.Select(Copy).ToArray()); }
    }

    public ValueTask<bool> InsertNamespaceAsync(NamespaceRecord record, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(record);
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            if (_namespaces.ContainsKey(record.Id) || _namespaces.Values.Any(n => n.Name == record.Name)) { return ValueTask.FromResult(false); }
            _namespaces.Add(record.Id, Copy(record));
            return ValueTask.FromResult(true);
        }
    }

    public ValueTask<bool> UpdateNamespaceAsync(NamespaceRecord record, long expectedVersion, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(record);
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            if (!_namespaces.TryGetValue(record.Id, out var old) || old.Version != expectedVersion
                || _namespaces.Values.Any(n => n.Id != record.Id && n.Name == record.Name)) { return ValueTask.FromResult(false); }
            _namespaces[record.Id] = Copy(record);
            if (record.PurgedAt is not null) { _purgedCells.RemoveWhere(p => p.Realm == record.Id); }
            return ValueTask.FromResult(true);
        }
    }

    public ValueTask MarkCellPurgedAsync(RealmId realm, CellId cell, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            if (_namespaces.TryGetValue(realm, out var record) && record.PurgedAt is null) { _purgedCells.Add((realm, cell)); }
        }
        return ValueTask.CompletedTask;
    }

    public ValueTask<int> CountPurgedCellsAsync(RealmId realm, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        lock (_gate) { return ValueTask.FromResult(_purgedCells.Count(p => p.Realm == realm)); }
    }

    public ValueTask<int> DeleteRealmVisibilityAsync(RealmId realm, int limit, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);
        ct.ThrowIfCancellationRequested();
        lock (_gate)
        {
            var keys = _entries.Keys.Where(k => k.Realm == realm).Take(limit).ToArray();
            foreach (var key in keys) { _entries.TryRemove(key, out _); }
            if (keys.Length < limit)
            {
                foreach (var key in _aliases.Keys.Where(k => k.Realm == realm).ToArray()) { _aliases.Remove(key); }
                foreach (var key in _scrubs.Keys.Where(k => k.Realm == realm).ToArray()) { _scrubs.Remove(key); }
            }
            return ValueTask.FromResult(keys.Length);
        }
    }

    /// <summary>Satırdan sütunu düşürür. Araya giren bir upsert olursa satır yeniden okunur.</summary>
    private bool ScrubEntry((RealmId Realm, Guid RunId) key, string column)
    {
        while (_entries.TryGetValue(key, out var old))
        {
            if (old.SearchAttributes is null) { return false; }
            var json = JsonNode.Parse(old.SearchAttributes)!.AsObject();
            if (json[column] is null) { return false; }
            json.Remove(column);
            if (_entries.TryUpdate(key, old with { SearchAttributes = json.ToJsonString() }, old)) { return true; }
        }
        return false;
    }

    private static Blob Copy(Blob blob) => new(blob.Data.ToArray(), blob.Format);
    private static NamespaceRecord Copy(NamespaceRecord record) => record with { Data = new Dictionary<string, string>(record.Data, StringComparer.Ordinal) };
    private static long Micros(DateTimeOffset t) => (t.UtcTicks - DateTimeOffset.UnixEpoch.UtcTicks) / 10;
    private static DateTimeOffset FromMicros(long micros) => DateTimeOffset.UnixEpoch.AddTicks(micros * 10);

    private static int CompareCursor(CatalogEntry entry, CatalogCursor cursor)
    {
        int c = (entry.CloseTime is null).CompareTo(cursor.CloseTime is null);
        if (c == 0 && entry.CloseTime is { } close && cursor.CloseTime is { } cursorClose) { c = Micros(close).CompareTo(Micros(cursorClose)); }
        if (c == 0) { c = Micros(entry.StartTime).CompareTo(Micros(cursor.StartTime)); }
        return c != 0 ? c : entry.RunId.CompareTo(cursor.RunId);
    }

    private static bool Matches(CatalogEntry entry, CatalogFilter? filter) => filter is null || Evaluate(entry, filter) == true;

    private static bool? Evaluate(CatalogEntry entry, CatalogFilter filter) => filter switch
    {
        CatalogAnd a => And(Evaluate(entry, a.Left), Evaluate(entry, a.Right)),
        CatalogOr o => Or(Evaluate(entry, o.Left), Evaluate(entry, o.Right)),
        CatalogNot n => Not(Evaluate(entry, n.Inner)),
        CatalogCompare c => Compare(ColumnValue(entry, c.Column), c.Value, c.Operator),
        CatalogIn i => In(ColumnValue(entry, i.Column), i.Values, i.Negated),
        CatalogBetween b => Between(ColumnValue(entry, b.Column), b.From, b.To, b.Negated),
        CatalogIsNull n => (ColumnValue(entry, n.Column) is not null) == n.Negated,
        CatalogStartsWith s => StartsWith(ColumnValue(entry, s.Column), s.Prefix, s.Negated),
        CatalogListContains l => ListContains(ColumnValue(entry, l.Column), l.Values) != l.Negated,
        CatalogTextMatch t => TextMatches(ColumnValue(entry, t.Column), t.Tokens) != t.Negated,
        CatalogNone => false,
        _ => throw new NotSupportedException($"Unknown filter {filter.GetType().Name}."),
    };

    private static bool? And(bool? a, bool? b) => a == false || b == false ? false : a == true && b == true ? true : null;
    private static bool? Or(bool? a, bool? b) => a == true || b == true ? true : a == false && b == false ? false : null;
    private static bool? Not(bool? value) => value is { } b ? !b : null;

    private static bool? Compare(object? value, object other, CatalogOperator op)
    {
        if (value is null) { return null; }
        int c = CompareValues(value, other);
        return op switch
        {
            CatalogOperator.Equal => c == 0,
            CatalogOperator.NotEqual => c != 0,
            CatalogOperator.Less => c < 0,
            CatalogOperator.LessOrEqual => c <= 0,
            CatalogOperator.Greater => c > 0,
            CatalogOperator.GreaterOrEqual => c >= 0,
            _ => throw new ArgumentOutOfRangeException(nameof(op)),
        };
    }

    private static bool? In(object? value, IReadOnlyList<object> values, bool negated) => value is null
        ? null : values.Any(v => CompareValues(value, v) == 0) != negated;
    private static bool? Between(object? value, object from, object to, bool negated) => value is null
        ? null : (CompareValues(value, from) >= 0 && CompareValues(value, to) <= 0) != negated;
    private static bool? StartsWith(object? value, string prefix, bool negated) => value is null
        ? null : ((string)value).StartsWith(prefix, StringComparison.Ordinal) != negated;
    private static bool ListContains(object? value, IReadOnlyList<string> values) => value is string[] list
        && list.Any(v => values.Contains(v, StringComparer.Ordinal));

    private static bool TextMatches(object? value, IReadOnlyList<string> tokens)
    {
        if (value is not string text) { return false; }
        var words = Words(text).ToHashSet(StringComparer.Ordinal);
        return tokens.Any(token =>
        {
            var terms = Words(token).ToArray();
            return terms.Length > 0 && terms.All(words.Contains);
        });
    }

    private static IEnumerable<string> Words(string text)
    {
        var word = new StringBuilder();
        foreach (var rune in text.ToLowerInvariant().EnumerateRunes())
        {
            if (Rune.IsLetterOrDigit(rune)) { word.Append(rune); }
            else if (word.Length > 0) { yield return word.ToString(); word.Clear(); }
        }
        if (word.Length > 0) { yield return word.ToString(); }
    }

    private static int CompareNullable(object? a, object? b) => a is null ? b is null ? 0 : -1 : b is null ? 1 : CompareValues(a, b);

    private static int CompareValues(object a, object b)
    {
        if (a is DateTimeOffset at) { a = Micros(at); }
        if (b is DateTimeOffset bt) { b = Micros(bt); }
        if (a is string sa && b is string sb) { return string.CompareOrdinal(sa, sb); }
        if (a is long al && b is double bd) { return CompareLongDouble(al, bd); }
        if (a is double ad && b is long bl) { return -CompareLongDouble(bl, ad); }
        return ((IComparable)a).CompareTo(b);
    }

    private static int CompareLongDouble(long value, double other)
    {
        if (double.IsNaN(other)) { return 1; }
        if (other >= 9223372036854775808d) { return -1; }
        if (other < -9223372036854775808d) { return 1; }
        long integral = (long)other;
        int comparison = value.CompareTo(integral);
        return comparison != 0 ? comparison : ((double)integral).CompareTo(other);
    }

    private static object? ColumnValue(CatalogEntry e, CatalogColumn column)
    {
        if (column.System)
        {
            return column.Name switch
            {
                "workflow_id" => e.FlowId,
                "run_id" => e.RunId,
                "workflow_type_name" => e.WorkflowType,
                "task_queue" => e.TaskQueue,
                "status" => (long)e.Status,
                "start_time" => Micros(e.StartTime),
                "execution_time" => Micros(e.ExecutionTime),
                "close_time" => e.CloseTime is { } close ? Micros(close) : null,
                "history_length" => e.HistoryLength,
                "history_size_bytes" => e.HistorySizeBytes,
                "execution_duration" => e.ExecutionDurationNanos,
                "state_transition_count" => e.StateTransitionCount,
                "parent_workflow_id" => e.ParentFlowId,
                "parent_run_id" => e.ParentRunId,
                "root_workflow_id" => e.RootFlowId,
                "root_run_id" => e.RootRunId,
                _ => throw new NotSupportedException($"Unknown column {column.Name}."),
            };
        }
        if (e.SearchAttributes is null) { return null; }
        using var json = JsonDocument.Parse(e.SearchAttributes);
        if (!json.RootElement.TryGetProperty(column.Name, out var value) || value.ValueKind == JsonValueKind.Null) { return null; }
        return column.Type switch
        {
            CatalogValueType.Keyword or CatalogValueType.Text => value.GetString(),
            CatalogValueType.KeywordList => value.EnumerateArray().Select(v => v.GetString()!).ToArray(),
            CatalogValueType.Int or CatalogValueType.Datetime => value.GetInt64(),
            CatalogValueType.Double => value.GetDouble(),
            CatalogValueType.Bool => value.GetBoolean(),
            _ => throw new NotSupportedException($"Unknown column type {column.Type}."),
        };
    }
}