using Seyir.Core.Ports;
using Seyir.Core.Visibility;

namespace Seyir.Core.Tests.Visibility;

/// <summary>
/// Sorgu dili Temporal'ın query converter'ı gibi kabul eder ve reddeder: Temporal'ın paylaşılan test vakaları aynı
/// sınıf hatayı (malformed, invalid expression, not supported, invalid search attribute) ya da başarıyı vermeli.
/// Seçili vakalarda çevrilen filtre ve hata mesajı da denetlenir.
/// </summary>
public sealed class VisibilityQueryTests
{
    private static readonly DateTimeOffset Now = new(2026, 3, 31, 17, 0, 0, TimeSpan.Zero);

    /// <summary>Temporal test eşleyicisinin takma adları (querytest: AliasForX01 → X01).</summary>
    private static readonly Dictionary<string, CatalogColumn> Aliases = new(StringComparer.Ordinal)
    {
        ["AliasForKeyword01"] = VisibilityQueries.PreallocatedColumns["Keyword01"],
        ["AliasWithHyphenFor-Keyword01"] = VisibilityQueries.PreallocatedColumns["Keyword01"],
        ["AliasForInt01"] = VisibilityQueries.PreallocatedColumns["Int01"],
        ["AliasForDouble01"] = VisibilityQueries.PreallocatedColumns["Double01"],
        ["AliasForBool01"] = VisibilityQueries.PreallocatedColumns["Bool01"],
        ["AliasForDatetime01"] = VisibilityQueries.PreallocatedColumns["Datetime01"],
        ["AliasForKeywordList01"] = VisibilityQueries.PreallocatedColumns["KeywordList01"],
        ["AliasForText01"] = VisibilityQueries.PreallocatedColumns["Text01"],
    };

    private static VisibilityQuery Parse(string query) => VisibilityQueries.Parse(query, Aliases, Now);

    [Theory]
    [MemberData(nameof(TemporalQueryVectors.All), MemberType = typeof(TemporalQueryVectors))]
    public void Temporal_query_vectors_are_accepted_or_rejected_the_same_way(string name, string query, string? expected)
    {
        Assert.NotNull(name);
        if (expected is null)
        {
            Parse(query);
            return;
        }
        var error = Assert.Throws<VisibilityQueryException>(() => Parse(query));
        Assert.StartsWith(expected + ":", error.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("workflowid = 'wid'", "invalid search attribute: workflowid")]
    [InlineData("AliasForKeyword01 = 123", "invalid expression: invalid value type for search attribute AliasForKeyword01 of type Keyword: 123 (type: int64)")]
    [InlineData("AliasForKeyword01 LIKE 'foo%'", "operation is not supported: operator 'LIKE' not supported for Keyword type search attribute 'AliasForKeyword01'")]
    [InlineData("HistoryLength = 'foo'", "invalid expression: invalid value type for search attribute HistoryLength of type Int: \"foo\" (type: string)")]
    [InlineData("AliasForBool01 BETWEEN false AND true", "invalid expression: cannot do range condition on search attribute 'AliasForBool01' of type Bool")]
    [InlineData("ExecutionStatus = 'Foo'", "invalid expression: invalid ExecutionStatus value 'Foo'")]
    [InlineData("ExecutionStatus = 42", "invalid expression: invalid ExecutionStatus value 42")]
    [InlineData("ExecutionStatus = 'Running,Completed'", "invalid expression: invalid ExecutionStatus value 'Running,Completed'")]
    [InlineData("ExecutionStatus = 'Running '", "invalid expression: invalid ExecutionStatus value 'Running '")]
    [InlineData("ExecutionDuration > 'foo'", "invalid expression: invalid duration value for search attribute ExecutionDuration: foo")]
    [InlineData("AliasForText01 = ''", "invalid expression: no tokens found filtering on Text type search attribute AliasForText01")]
    [InlineData("StartTime = 'foo'", "invalid expression: unable to parse datetime 'foo'")]
    [InlineData("GROUP BY WorkflowId", "operation is not supported: 'GROUP BY' clause is not supported for search attribute WorkflowId")]
    [InlineData("WorkflowId = 'wid' LIMIT 10", "operation is not supported: 'LIMIT' clause")]
    [InlineData("WorkflowId", "invalid expression: incomplete expression")]
    [InlineData("AliasForInt01 = ~1", "operation is not supported: unary operator \"~\"")]
    public void Error_messages_match_temporal(string query, string message) =>
        Assert.Equal(message, Assert.Throws<VisibilityQueryException>(() => Parse(query)).Message);

    [Fact]
    public void Values_are_converted_to_the_stored_types()
    {
        var statusAndTime = (CatalogAnd)Parse("ExecutionStatus = 'Running' AND StartTime > NOW() - '24h'").Where!;
        var status = Assert.IsType<CatalogCompare>(statusAndTime.Left);
        Assert.Equal(("status", 1L), (status.Column.Name, status.Value));
        var start = Assert.IsType<CatalogCompare>(statusAndTime.Right);
        Assert.Equal(Now.AddHours(-24), start.Value);
        Assert.True(start.Column.System);

        var duration = Assert.IsType<CatalogBetween>(Parse("ExecutionDuration BETWEEN '1s' AND '00:01:00'").Where);
        Assert.Equal((1_000_000_000L, 60_000_000_000L), ((long)duration.From, (long)duration.To));

        var time = Assert.IsType<CatalogCompare>(Parse("StartTime > '2020-01-02T15:04:05.123456789-07:00'").Where);
        Assert.Equal(new DateTimeOffset(2020, 1, 2, 22, 4, 5, TimeSpan.Zero).AddTicks(1234567), time.Value);

        var list = Assert.IsType<CatalogListContains>(Parse("AliasForKeywordList01 NOT IN ('foo', 'bar')").Where);
        Assert.Equal(new[] { "foo", "bar" }, list.Values);
        Assert.True(list.Negated);

        var text = Assert.IsType<CatalogTextMatch>(Parse("AliasForText01 = '  foo   bar '").Where);
        Assert.Equal(new[] { "foo", "bar" }, text.Tokens);

        var prefix = Assert.IsType<CatalogStartsWith>(Parse("TaskQueue NOT STARTS_WITH 'a%b_c'").Where);
        Assert.Equal(("a%b_c", true), (prefix.Prefix, prefix.Negated));

        // Geçersiz run kimliği hiçbir run'a eşit değil (hata değil).
        Assert.IsType<CatalogNone>(Parse("RunId = 'rid'").Where);
        var run = Guid.NewGuid();
        Assert.Equal(run, Assert.IsType<CatalogCompare>(Parse($"RunId = '{run}'").Where).Value);

        var grouped = Parse("WorkflowType = 'wtype' GROUP BY ExecutionStatus");
        Assert.Equal("status", grouped.GroupBy!.Name);
        Assert.IsType<CatalogCompare>(grouped.Where);
        Assert.Null(Parse("   ").Where);

        // Temporal gibi yalnızca büyük/küçük harfli tireli biçim eşleşir.
        Assert.IsType<CatalogNone>(Parse($"RunId = '{run.ToString().ToUpperInvariant()}'").Where);
        Assert.IsType<CatalogNone>(Parse($"RunId = '{run:N}'").Where);
    }

    [Fact]
    public void Queries_without_namespace_division_only_see_undivided_runs()
    {
        Assert.Equal(VisibilityQueries.DefaultNamespaceDivision, Parse("").Filter);
        var plain = Parse("WorkflowId = 'w'");
        Assert.Equal(new CatalogAnd(plain.Where!, VisibilityQueries.DefaultNamespaceDivision), plain.Filter);

        var divided = Parse("TemporalNamespaceDivision = 'TemporalScheduler'");
        Assert.Same(divided.Where, divided.Filter);
        var grouped = Parse("GROUP BY TemporalNamespaceDivision");
        Assert.Null(grouped.Filter);
    }

    [Theory]
    [InlineData("deep parentheses")]
    [InlineData("deep not")]
    [InlineData("deep unary")]
    [InlineData("long or")]
    [InlineData("long tuple")]
    [InlineData("long sum")]
    [InlineData("long text")]
    [InlineData("long query")]
    public void Oversized_queries_are_rejected_before_they_exhaust_the_stack(string shape)
    {
        string query = shape switch
        {
            "deep parentheses" => new string('(', 1000) + "WorkflowId = 'w'" + new string(')', 1000),
            "deep not" => string.Concat(Enumerable.Repeat("NOT ", 1000)) + "WorkflowId = 'w'",
            "deep unary" => "AliasForInt01 = " + new string('-', 1000) + "1",
            "long or" => string.Join(" OR ", Enumerable.Repeat("WorkflowId = 'w'", 501)),
            "long tuple" => "WorkflowId IN (" + string.Join(", ", Enumerable.Repeat("'w'", 1001)) + ")",
            "long sum" => "StartTime > NOW()" + string.Concat(Enumerable.Repeat(" + 1", 1001)),
            "long text" => "AliasForText01 = '" + string.Join(" ", Enumerable.Range(0, 1001)) + "'",
            _ => "WorkflowId = '" + new string('w', QueryParserLimit) + "'",
        };
        var error = Assert.Throws<VisibilityQueryException>(() => Parse(query));
        Assert.StartsWith("invalid expression: query is too complex", error.Message, StringComparison.Ordinal);

        // Sınırın altı geçer.
        Parse(string.Join(" OR ", Enumerable.Repeat("WorkflowId = 'w'", 500)));
        Parse(new string('(', 60) + "WorkflowId = 'w'" + new string(')', 60));
    }

    private const int QueryParserLimit = 32 * 1024;

    [Theory]
    [InlineData("StartTime < NOW() + '9000000d'", "invalid expression: invalid duration in \"NOW() + '9000000d'\"")]
    [InlineData("ExecutionDuration > '99999999999:00:00'", "invalid expression: invalid duration value for search attribute ExecutionDuration: 99999999999:00:00")]
    [InlineData("ExecutionDuration > '3000000h'", "invalid expression: invalid duration value for search attribute ExecutionDuration: 3000000h")]
    [InlineData("ExecutionDuration > '1:60:00'", "invalid expression: invalid duration value for search attribute ExecutionDuration: 1:60:00")]
    public void Out_of_range_values_are_invalid_expressions(string query, string message) =>
        Assert.Equal(message, Assert.Throws<VisibilityQueryException>(() => Parse(query)).Message);

    [Theory]
    [InlineData("10s", 10_000_000_000L)]
    [InlineData("1h30m", 5_400_000_000_000L)]
    [InlineData("-1.5h", -5_400_000_000_000L)]
    [InlineData("2d", 172_800_000_000_000L)]
    [InlineData("300ms", 300_000_000L)]
    [InlineData("00:10:30", 630_000_000_000L)]
    [InlineData("1000", 1000L)]
    [InlineData("1:2:3", 3_723_000_000_000L)]
    public void Durations_follow_temporal(string text, long nanos)
    {
        Assert.True(VisibilityQueries.TryParseDuration(text, out var duration));
        Assert.Equal(nanos / 100, duration.Ticks);
    }
}
