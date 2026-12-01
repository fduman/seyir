using Google.Protobuf;
using Seyir.Core.Flows;
using Seyir.Core.Ports;
using Seyir.Core.Visibility;
using Temporalio.Api.Command.V1;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;

namespace Seyir.Core.Tests.Visibility;

/// <summary>Search attribute doğrulaması (Temporal: searchattribute.Validator mesajları) ve görünürlük sütunlarına çeviri.</summary>
public sealed class SearchAttributeSchemaTests
{
    private static readonly SearchAttributeSchema Schema = new(
    [
        new SearchAttributeAlias("CustomerId", "Keyword01", CatalogValueType.Keyword),
        new SearchAttributeAlias("Amount", "Int01", CatalogValueType.Int),
        new SearchAttributeAlias("Price", "Double01", CatalogValueType.Double),
        new SearchAttributeAlias("Vip", "Bool01", CatalogValueType.Bool),
        new SearchAttributeAlias("DueAt", "Datetime01", CatalogValueType.Datetime),
        new SearchAttributeAlias("Tags", "KeywordList01", CatalogValueType.KeywordList),
        new SearchAttributeAlias("Notes", "Text01", CatalogValueType.Text),
    ]);

    private static Payload Json(string json) => new()
    {
        Metadata = { ["encoding"] = ByteString.CopyFromUtf8("json/plain") },
        Data = ByteString.CopyFromUtf8(json),
    };

    private static readonly Payload Null = new() { Metadata = { ["encoding"] = ByteString.CopyFromUtf8("binary/null") } };

    private static SearchAttributes Attributes(params (string Name, Payload Value)[] fields)
    {
        var attributes = new SearchAttributes();
        foreach (var (name, value) in fields)
        {
            attributes.IndexedFields[name] = value;
        }
        return attributes;
    }

    [Fact]
    public void Valid_values_of_every_type_become_column_json()
    {
        var attributes = Attributes(
            ("CustomerId", Json("\"c-1\"")),
            ("Amount", Json("42")),
            ("Price", Json("[9.5]")), // tek elemanlı liste değerin kendisi
            ("Vip", Json("true")),
            ("DueAt", Json("\"2026-01-02T03:04:05.123456+03:00\"")),
            ("Tags", Json("[\"a\",\"b\"]")),
            ("Notes", Json("\"hello world\"")),
            ("TemporalChangeVersion", Json("[\"v2-1\"]")),
            ("BatcherNamespace", Json("\"ns\""))); // önceden tanımlı, sütunu yok: saklanır, yazılmaz
        Assert.Null(Schema.Validate(attributes, SearchAttributeLimits.Default));
        long dueMicros = (new DateTimeOffset(2026, 1, 2, 0, 4, 5, TimeSpan.Zero).UtcTicks - DateTimeOffset.UnixEpoch.UtcTicks) / 10 + 123456;
        Assert.Equal(
            "{\"Int01\":42,\"Keyword01\":\"c-1\",\"Datetime01\":" + dueMicros + ",\"Text01\":\"hello world\",\"Double01\":9.5," +
            "\"KeywordList01\":[\"a\",\"b\"],\"TemporalChangeVersion\":[\"v2-1\"],\"Bool01\":true}",
            Schema.ToCatalogJson(attributes));
    }

    [Fact]
    public void Removed_or_empty_values_are_not_written()
    {
        var attributes = Attributes(("CustomerId", Json("\"c-1\"")), ("Amount", Null), ("Tags", Json("[]")));
        Assert.Null(Schema.Validate(attributes, SearchAttributeLimits.Default));
        Assert.Equal("{\"Keyword01\":\"c-1\"}", Schema.ToCatalogJson(attributes));
        // Kaydı silinmiş attribute'un değeri (olayda takma adla kalır) yazılmaz.
        Assert.Null(SearchAttributeSchema.Empty.ToCatalogJson(attributes));
        Assert.Null(Schema.ToCatalogJson(null));
    }

    [Theory]
    [InlineData("Nope", "\"x\"", "search attribute Nope is not defined")]
    [InlineData("Keyword01", "\"x\"", "search attribute Keyword01 is not defined")]
    [InlineData("WorkflowId", "\"x\"", "WorkflowId attribute can't be set in SearchAttributes")]
    [InlineData("Amount", "\"x\"", "invalid value for search attribute Amount of type Int: \"x\"")]
    [InlineData("Amount", "1.5", "invalid value for search attribute Amount of type Int: 1.5")]
    [InlineData("Amount", "[1,2]", "invalid value for search attribute Amount of type Int: [1,2]")]
    [InlineData("Tags", "\"a\"", "invalid value for search attribute Tags of type KeywordList: \"a\"")]
    [InlineData("Tags", "[1]", "invalid value for search attribute Tags of type KeywordList: [1]")]
    [InlineData("DueAt", "\"yesterday\"", "invalid value for search attribute DueAt of type Datetime: \"yesterday\"")]
    [InlineData("Vip", "1", "invalid value for search attribute Vip of type Bool: 1")]
    public void Invalid_values_are_rejected_with_temporal_messages(string name, string json, string message) =>
        Assert.Equal(message, Schema.Validate(Attributes((name, Json(json))), SearchAttributeLimits.Default));

    [Fact]
    public void Sizes_and_counts_are_limited()
    {
        var limits = new SearchAttributeLimits(MaxKeys: 2, MaxValueBytes: 8, MaxTotalBytes: 64);
        Assert.Equal("number of search attributes 3 exceeds limit 2",
            Schema.Validate(Attributes(("CustomerId", Json("\"a\"")), ("Amount", Json("1")), ("Vip", Json("true"))), limits));
        Assert.Equal("search attribute CustomerId value size 12 exceeds size limit 8",
            Schema.Validate(Attributes(("CustomerId", Json("\"0123456789\""))), limits));
        var big = Attributes(("CustomerId", Json("\"ab\"")), ("Notes", Json("\"cd\"")));
        int total = big.CalculateSize();
        Assert.Equal($"total size of search attributes {total} exceeds size limit {total - 1}",
            Schema.Validate(big, limits with { MaxTotalBytes = total - 1 }));
    }

    [Fact]
    public void Reserved_names_cannot_be_registered()
    {
        Assert.True(SearchAttributeSchema.IsReserved("WorkflowId"));
        Assert.True(SearchAttributeSchema.IsReserved("TemporalChangeVersion"));
        Assert.True(SearchAttributeSchema.IsReserved("TemporalAnything"));
        Assert.True(SearchAttributeSchema.IsReserved("Memo"));
        Assert.True(SearchAttributeSchema.IsReserved("Keyword01"));
        Assert.False(SearchAttributeSchema.IsReserved("CustomerId"));
    }

    [Fact]
    public void Upserts_child_starts_and_continue_as_new_are_validated_against_the_schema()
    {
        var realm = new RealmId(Guid.NewGuid());
        var t0 = new DateTimeOffset(2026, 12, 1, 9, 0, 0, TimeSpan.Zero);
        FlowMachine Running()
        {
            var m = FlowMachine.Start(new FlowStartRequest(realm, "f", "r", "T", "q", null, null, TimeSpan.FromSeconds(10), "c")
            {
                SearchAttributes = Attributes(("CustomerId", Json("\"c-1\""))),
            }, Guid.NewGuid(), Guid.NewGuid(), t0);
            Assert.Equal(FlowOpResult.Ok, m.RecordTurnStarted(m.Info.Turn.ScheduledEventId, "p", "w", t0));
            m.TakeChanges();
            return m;
        }

        var bad = new Command
        {
            CommandType = CommandType.UpsertWorkflowSearchAttributes,
            UpsertWorkflowSearchAttributesCommandAttributes = new UpsertWorkflowSearchAttributesCommandAttributes { SearchAttributes = Attributes(("Amount", Json("\"x\""))) },
        };
        var m = Running();
        Assert.Equal(FlowOpResult.Rejected, m.CompleteTurn(m.Info.Turn.StartedEventId, new TurnCompletion([bad], "w") { SearchAttributeSchema = Schema }, t0));
        Assert.Equal((WorkflowTaskFailedCause.BadSearchAttributes, "invalid value for search attribute Amount of type Int: \"x\""),
            (m.LastRejection!.Value.Cause, m.LastRejection!.Value.Message));

        var child = new Command
        {
            CommandType = CommandType.StartChildWorkflowExecution,
            StartChildWorkflowExecutionCommandAttributes = new StartChildWorkflowExecutionCommandAttributes
            {
                WorkflowId = "child",
                WorkflowType = new WorkflowType { Name = "T" },
                TaskQueue = new Temporalio.Api.TaskQueue.V1.TaskQueue { Name = "q" },
                SearchAttributes = Attributes(("Nope", Json("1"))),
            },
        };
        var n = Running();
        Assert.Equal(FlowOpResult.Rejected, n.CompleteTurn(n.Info.Turn.StartedEventId, new TurnCompletion([child], "w") { SearchAttributeSchema = Schema }, t0));
        Assert.Equal("search attribute Nope is not defined", n.LastRejection!.Value.Message);

        // Geçerli upsert olaya ve duruma takma adla yazılır; başlangıçtakiyle birleşir.
        var good = new Command
        {
            CommandType = CommandType.UpsertWorkflowSearchAttributes,
            UpsertWorkflowSearchAttributesCommandAttributes = new UpsertWorkflowSearchAttributesCommandAttributes { SearchAttributes = Attributes(("Amount", Json("7"))) },
        };
        var o = Running();
        Assert.Equal(FlowOpResult.Ok, o.CompleteTurn(o.Info.Turn.StartedEventId, new TurnCompletion([good], "w") { SearchAttributeSchema = Schema }, t0));
        Assert.Equal(["Amount", "CustomerId"], o.Info.SearchAttributes.IndexedFields.Keys.Order(StringComparer.Ordinal));
        Assert.Equal("{\"Int01\":7,\"Keyword01\":\"c-1\"}", CatalogEntries.Of(o, 1, Schema).SearchAttributes);
    }
}
