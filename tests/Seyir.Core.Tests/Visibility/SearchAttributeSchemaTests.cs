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
        Assert.Equal(message, Schema.Validate(Attributes((name, Json(json))), SearchAttributeLimits.Default)?.Message);

    [Fact]
    public void Sizes_and_counts_are_limited()
    {
        var limits = new SearchAttributeLimits(MaxKeys: 2, MaxValueBytes: 8, MaxTotalBytes: 64);
        Assert.Equal(new SearchAttributeError("number of search attributes 3 exceeds limit 2"),
            Schema.Validate(Attributes(("CustomerId", Json("\"a\"")), ("Amount", Json("1")), ("Vip", Json("true"))), limits));
        Assert.Equal(new SearchAttributeError("search attribute CustomerId value size 12 exceeds size limit 8", SizeLimit: true),
            Schema.Validate(Attributes(("CustomerId", Json("\"0123456789\""))), limits));
        var big = Attributes(("CustomerId", Json("\"ab\"")), ("Notes", Json("\"cd\"")));
        int total = big.CalculateSize();
        Assert.Equal(new SearchAttributeError($"total size of search attributes {total} exceeds size limit {total - 1}", SizeLimit: true),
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

    [Theory]
    [InlineData("CustomerId", "\"a\\u0000b\"")]
    [InlineData("Tags", "[\"a\\u0000\"]")]
    [InlineData("CustomerId", "\"\\ud800\"")]
    public void Values_postgres_or_dotnet_cannot_store_are_invalid(string name, string json)
    {
        var attributes = Attributes((name, Json(json)));
        Assert.StartsWith($"invalid value for search attribute {name}", Schema.Validate(attributes, SearchAttributeLimits.Default)!.Message, StringComparison.Ordinal);
        Assert.Null(Schema.ToCatalogJson(attributes));
    }

    [Fact]
    public void Empty_values_include_null_and_empty_lists()
    {
        Assert.True(SearchAttributeSchema.IsEmptyValue(Null));
        Assert.True(SearchAttributeSchema.IsEmptyValue(new Payload()));
        Assert.True(SearchAttributeSchema.IsEmptyValue(Json("null")));
        Assert.True(SearchAttributeSchema.IsEmptyValue(Json("[]")));
        Assert.False(SearchAttributeSchema.IsEmptyValue(Json("[\"a\"]")));
        Assert.False(SearchAttributeSchema.IsEmptyValue(Json("0")));
    }

    [Fact]
    public void Unregistered_names_already_in_the_run_may_only_be_deleted()
    {
        bool InRun(string name) => name == "Legacy";
        Assert.Null(Schema.Validate(Attributes(("Legacy", Null)), SearchAttributeLimits.Default, InRun));
        Assert.Null(Schema.Validate(Attributes(("Legacy", Json("[]"))), SearchAttributeLimits.Default, InRun));
        Assert.Equal("search attribute Legacy is not defined", Schema.Validate(Attributes(("Legacy", Json("\"x\""))), SearchAttributeLimits.Default, InRun)!.Message);
        Assert.Equal("search attribute Other is not defined", Schema.Validate(Attributes(("Other", Null)), SearchAttributeLimits.Default, InRun)!.Message);
    }

    private static FlowMachine RunningWith(SearchAttributes? attributes, DateTimeOffset t0)
    {
        var m = FlowMachine.Start(new FlowStartRequest(new RealmId(Guid.NewGuid()), "f", "r", "T", "q", null, null, TimeSpan.FromSeconds(10), "c")
        {
            SearchAttributes = attributes,
        }, Guid.NewGuid(), Guid.NewGuid(), t0);
        Assert.Equal(FlowOpResult.Ok, m.RecordTurnStarted(m.Info.Turn.ScheduledEventId, "p", "w", t0));
        m.TakeChanges();
        return m;
    }

    private static Command Upsert(SearchAttributes attributes) => new()
    {
        CommandType = CommandType.UpsertWorkflowSearchAttributes,
        UpsertWorkflowSearchAttributesCommandAttributes = new UpsertWorkflowSearchAttributesCommandAttributes { SearchAttributes = attributes },
    };

    [Fact]
    public void Upserts_delete_legacy_names_and_merged_size_violations_terminate()
    {
        var t0 = new DateTimeOffset(2026, 12, 1, 9, 0, 0, TimeSpan.Zero);
        // Kayıt zorunlu olmadan önce yazılmış ad: silinebilir; boş liste de siler; başlangıçtaki boş değerler atılır.
        var m = RunningWith(Attributes(("Legacy", Json("\"x\"")), ("CustomerId", Json("\"c\"")), ("Amount", Null)), t0);
        Assert.Equal(["CustomerId", "Legacy"], m.Info.SearchAttributes.IndexedFields.Keys.Order(StringComparer.Ordinal));
        var delete = Upsert(Attributes(("Legacy", Null), ("CustomerId", Json("[]"))));
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(m.Info.Turn.StartedEventId, new TurnCompletion([delete], "w") { SearchAttributeSchema = Schema }, t0));
        Assert.Empty(m.Info.SearchAttributes.IndexedFields);

        // Birleşmiş hal 40 KB'ı aşarsa workflow sonlandırılır (Temporal); komut tek başına geçerli olsa bile.
        var n = RunningWith(Attributes(("Legacy", Json($"\"{new string('x', 39_000)}\""))), t0);
        var upsert = Upsert(Attributes(("CustomerId", Json($"\"{new string('y', 2000)}\""))));
        Assert.Null(Schema.Validate(Attributes(("CustomerId", Json($"\"{new string('y', 2000)}\""))), SearchAttributeLimits.Default));
        Assert.Equal(FlowOpResult.Rejected, n.CompleteTurn(n.Info.Turn.StartedEventId, new TurnCompletion([upsert], "w") { SearchAttributeSchema = Schema }, t0));
        Assert.Equal(WorkflowTaskFailedCause.BadSearchAttributes, n.LastRejection!.Value.Cause);
        Assert.StartsWith("total size of search attributes", n.LastRejection!.Value.Message, StringComparison.Ordinal);
        Assert.True(n.LastRejection!.Value.Terminates);
        Assert.False(n.IsRunning);
    }

    [Fact]
    public void Continue_as_new_carries_only_the_commands_attributes_and_waits_for_the_cluster_format()
    {
        var t0 = new DateTimeOffset(2026, 12, 1, 9, 0, 0, TimeSpan.Zero);
        static Command Can(SearchAttributes? attributes) => new()
        {
            CommandType = CommandType.ContinueAsNewWorkflowExecution,
            ContinueAsNewWorkflowExecutionCommandAttributes = new ContinueAsNewWorkflowExecutionCommandAttributes { SearchAttributes = attributes },
        };

        var m = RunningWith(Attributes(("CustomerId", Json("\"c\""))), t0);
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(m.Info.Turn.StartedEventId, new TurnCompletion([Can(null)], "w") { SearchAttributeSchema = Schema }, t0));
        Assert.Null(m.TakeSuccessor()!.Request.SearchAttributes); // Temporal: komutta yoksa taşınmaz

        var n = RunningWith(null, t0);
        Assert.Equal(FlowOpResult.Ok, n.CompleteTurn(n.Info.Turn.StartedEventId,
            new TurnCompletion([Can(Attributes(("Amount", Json("3"))))], "w") { SearchAttributeSchema = Schema }, t0));
        Assert.Equal(["Amount"], n.TakeSuccessor()!.Request.SearchAttributes!.IndexedFields.Keys);

        var o = RunningWith(null, t0);
        Assert.Equal(FlowOpResult.Rejected, o.CompleteTurn(o.Info.Turn.StartedEventId,
            new TurnCompletion([Can(Attributes(("Amount", Json("3"))))], "w") { SearchAttributeSchema = Schema, NewRunSearchAttributes = false }, t0));
        Assert.Equal(WorkflowTaskFailedCause.FeatureDisabled, o.LastRejection!.Value.Cause);
        Assert.True(o.IsRunning);
    }
}
