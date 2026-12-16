using Google.Protobuf;
using Seyir.Core.Lanes;
using Seyir.Core.Nexus;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.Failure.V1;
using Temporalio.Api.Nexus.V1;
using NexusFailure = Temporalio.Api.Nexus.V1.Failure;
using TemporalFailure = Temporalio.Api.Failure.V1.Failure;

namespace Seyir.Core.Tests.Nexus;

/// <summary>Worker cevabının işlemin sonucuna çevrilmesi, hata ve link biçimleri.</summary>
public sealed class NexusFailuresTests
{
    private static (NexusCallOutcome Outcome, bool TargetFailed) Classify(NexusOfferResult answer) => NexusFailures.Classify(answer, 100, 10, 0.5);

    private static NexusOfferResult Start(Action<StartOperationResponse> edit)
    {
        var start = new StartOperationResponse();
        edit(start);
        return new NexusOfferResult(new Response { StartOperation = start }, null, null);
    }

    private static NexusFailure Wire(string message, string type = "", string details = "", NexusFailure? cause = null)
    {
        var failure = new NexusFailure { Message = message, Details = ByteString.CopyFromUtf8(details), Cause = cause };
        if (type.Length > 0)
        {
            failure.Metadata["type"] = type;
        }
        return failure;
    }

    [Fact]
    public void Success_and_start_are_classified()
    {
        var done = Assert.IsType<NexusCallOutcome.Completed>(Classify(Start(s => s.SyncSuccess = new() { Payload = new() { Data = ByteString.CopyFromUtf8("1") } })).Outcome);
        Assert.Equal("1", done.Result!.Data.ToStringUtf8());
        Assert.IsType<NexusCallOutcome.Failed>(Classify(Start(s => s.SyncSuccess = new() { Payload = new() { Data = ByteString.CopyFrom(new byte[200]) } })).Outcome);
        Assert.Equal("t", Assert.IsType<NexusCallOutcome.Started>(Classify(Start(s => s.AsyncSuccess = new() { OperationToken = "t" })).Outcome).Token);
        Assert.IsType<NexusCallOutcome.Failed>(Classify(Start(s => s.AsyncSuccess = new() { OperationToken = new string('t', 11) })).Outcome);
    }

    [Fact]
    public void Operation_failure_is_final_and_cancellation_is_separate()
    {
        var failed = Classify(Start(s => s.Failure = new TemporalFailure { Message = "x", ApplicationFailureInfo = new() }));
        Assert.Equal("x", Assert.IsType<NexusCallOutcome.Failed>(failed.Outcome).Cause.Message);
        Assert.False(failed.TargetFailed);
        Assert.IsType<NexusCallOutcome.Canceled>(Classify(Start(s => s.Failure = new TemporalFailure { CanceledFailureInfo = new() })).Outcome);
#pragma warning disable CS0612
        var old = Classify(Start(s => s.OperationError = new() { OperationState = "canceled", Failure = Wire("iptal") }));
#pragma warning restore CS0612
        var canceled = Assert.IsType<NexusCallOutcome.Canceled>(old.Outcome).Cause;
        Assert.NotNull(canceled.CanceledFailureInfo);
        Assert.Equal("iptal", canceled.Message);
    }

    [Theory]
    [InlineData("BAD_REQUEST", NexusHandlerErrorRetryBehavior.Unspecified, false)]
    [InlineData("BAD_REQUEST", NexusHandlerErrorRetryBehavior.Retryable, true)]
    [InlineData("INTERNAL", NexusHandlerErrorRetryBehavior.Unspecified, true)]
    [InlineData("INTERNAL", NexusHandlerErrorRetryBehavior.NonRetryable, false)]
    [InlineData("YENİ_TÜR", NexusHandlerErrorRetryBehavior.Unspecified, true)]
    public void Handler_errors_are_retried_by_behavior_then_type(string type, NexusHandlerErrorRetryBehavior behavior, bool retried)
    {
        var failure = new TemporalFailure { NexusHandlerFailureInfo = new() { Type = type, RetryBehavior = behavior } };
        foreach (var answer in new[]
        {
            new NexusOfferResult(null, null, failure),
            new NexusOfferResult(null, new HandlerError { ErrorType = type, RetryBehavior = behavior }, null),
        })
        {
            var (outcome, targetFailed) = Classify(answer);
            Assert.Equal(retried, outcome is NexusCallOutcome.Retry);
            Assert.Equal(retried, targetFailed);
        }
    }

    [Fact]
    public void Silence_and_empty_answers_are_retried()
    {
        var timeout = Classify(new NexusOfferResult(null, null, null, TimedOut: true));
        Assert.Equal("UPSTREAM_TIMEOUT", Assert.IsType<NexusCallOutcome.Retry>(timeout.Outcome).Cause.NexusHandlerFailureInfo.Type);
        Assert.True(timeout.TargetFailed);
        Assert.Equal("empty outcome", Assert.IsType<NexusCallOutcome.Retry>(Classify(new NexusOfferResult(new Response(), null, null)).Outcome).Cause.Message);
    }

    [Fact]
    public void Nexus_failures_convert_to_temporal_failures()
    {
        var temporal = NexusFailures.ToTemporal(Wire("dış", "temporal.api.failure.v1.Failure",
            """{"applicationFailureInfo":{"type":"Declined","nonRetryable":true},"bilinmeyen":1}""", Wire("iç")));
        Assert.Equal(("dış", "Declined", "iç"), (temporal.Message, temporal.ApplicationFailureInfo.Type, temporal.Cause.Message));

        var handler = NexusFailures.ToTemporal(Wire("h", "nexus.HandlerError", """{"type":"NOT_FOUND","retryableOverride":true}"""));
        Assert.Equal(("NOT_FOUND", NexusHandlerErrorRetryBehavior.Retryable), (handler.NexusHandlerFailureInfo.Type, handler.NexusHandlerFailureInfo.RetryBehavior));

        Assert.NotNull(NexusFailures.ToTemporal(Wire("c", "nexus.OperationError", """{"state":"canceled"}""")).CanceledFailureInfo);

        var other = NexusFailures.ToTemporal(Wire("o", "özel", """{"a":1}"""));
        Assert.Equal("NexusFailure", other.ApplicationFailureInfo.Type);
        Assert.Contains("\"details\":{\"a\":1}", other.ApplicationFailureInfo.Details.Payloads_.Single().Data.ToStringUtf8(), StringComparison.Ordinal);

        var broken = NexusFailures.ToTemporal(Wire("b", "nexus.HandlerError", "{"));
        Assert.Equal(("b", "NexusFailure"), (broken.Message, broken.ApplicationFailureInfo.Type));
    }

    [Fact]
    public void Links_round_trip_and_unknown_ones_are_skipped()
    {
        var sent = NexusLinks.ToEvent("orders ns", "sipariş/1", "run-1", 5, EventType.NexusOperationScheduled);
        Assert.StartsWith("temporal:///namespaces/orders%20ns/workflows/", sent.Url, StringComparison.Ordinal);
        Assert.EndsWith("/history?eventID=5&eventType=NexusOperationScheduled&referenceType=EventReference", sent.Url, StringComparison.Ordinal);
        Link Other(string type, string url) => new() { Type = type, Url = url };
        var links = NexusLinks.ToTemporal(
        [
            sent,
            Other(sent.Type, "temporal:///namespaces/n/workflows/w/r/history?eventType=EVENT_TYPE_WORKFLOW_EXECUTION_STARTED&referenceType=RequestIdReference&requestID=q"),
            Other("temporal.api.common.v1.Link.Activity", "temporal:///namespaces/n/activities/a/r/details"),
            Other("temporal.api.common.v1.Link.Workflow", "temporal:///namespaces/n/workflows/w%2F1/r?reason=Query+processed"),
            Other("temporal.api.common.v1.Link.Workflow", "temporal:///namespaces/n/workflows/w/r/history"),
            Other(sent.Type, "temporal:///namespaces/n/workflows/w/r?eventType=WorkflowExecutionStarted&referenceType=EventReference"),
            Other(sent.Type, "https://example.com/x"),
            Other("başka", sent.Url),
            Other(sent.Type, "temporal:///namespaces/n/workflows/w/r/history?eventType=Yok&referenceType=EventReference"),
        ]);
        Assert.Equal(4, links.Count);
        Assert.Equal(("w/1", "r", "Query processed"), (links[3].Workflow.WorkflowId, links[3].Workflow.RunId, links[3].Workflow.Reason));
        var e = links[0].WorkflowEvent;
        Assert.Equal(("orders ns", "sipariş/1", "run-1", 5L, EventType.NexusOperationScheduled), (e.Namespace, e.WorkflowId, e.RunId, e.EventRef.EventId, e.EventRef.EventType));
        Assert.Equal(("q", EventType.WorkflowExecutionStarted), (links[1].WorkflowEvent.RequestIdRef.RequestId, links[1].WorkflowEvent.RequestIdRef.EventType));
        Assert.Equal("a", links[2].Activity.ActivityId);
    }

    [Fact]
    public void Metric_outcomes_use_temporal_names_and_bound_the_error_type()
    {
        static NexusOfferResult Error(string type) => new(null, null, new TemporalFailure { Message = "x", NexusHandlerFailureInfo = new() { Type = type } });
        Assert.Equal("successful", NexusFailures.OutcomeTag(Start(s => s.SyncSuccess = new())));
        Assert.Equal("pending", NexusFailures.OutcomeTag(Start(s => s.AsyncSuccess = new() { OperationToken = "t" })));
        Assert.Equal("operation-unsuccessful:failed", NexusFailures.OutcomeTag(Start(s => s.Failure = new TemporalFailure { ApplicationFailureInfo = new() })));
        Assert.Equal("operation-unsuccessful:canceled", NexusFailures.OutcomeTag(Start(s => s.Failure = new TemporalFailure { CanceledFailureInfo = new() })));
        Assert.Equal("successful", NexusFailures.OutcomeTag(new(new Response { CancelOperation = new() }, null, null)));
        Assert.Equal("request-timeout", NexusFailures.OutcomeTag(new(null, null, null, TimedOut: true)));
        Assert.Equal("handler-error:UNAVAILABLE", NexusFailures.OutcomeTag(Error("UNAVAILABLE")));
        Assert.Equal("handler-error:UNKNOWN", NexusFailures.OutcomeTag(Error("uydurma-" + Guid.NewGuid())));
    }

    [Theory]
    [InlineData("bozuk")]
    [InlineData("""{"source":"\\ud800"}""")] // System.Text.Json kabul eder, protobuf çözücüsü InvalidJsonException atar
    public void Malformed_details_never_escape_whatever_their_depth(string details)
    {
        var inner = Wire("iç", "temporal.api.failure.v1.Failure", details);
        foreach (var failure in new[] { inner, Wire("dış", "temporal.api.failure.v1.Failure", "{}", inner) })
        {
            Assert.Equal(failure.Message, NexusFailures.ToTemporal(failure).Message);
            var answer = new NexusOfferResult(null, new HandlerError { ErrorType = "BAD_REQUEST", Failure = failure }, null);
            Assert.IsType<NexusCallOutcome.Failed>(Classify(answer).Outcome);
            Assert.Equal("handler-error:BAD_REQUEST", NexusFailures.OutcomeTag(answer));
        }
    }

    [Fact]
    public void Links_of_a_handler_are_limited_without_losing_the_answer()
    {
        static Link Valid(string id) => new() { Type = "temporal.api.common.v1.Link.Workflow", Url = $"temporal:///namespaces/ns/workflows/{id}/run" };
        var links = NexusLinks.ToTemporal([Valid(new string('x', 5_000)), .. Enumerable.Range(0, 30).Select(i => Valid($"w{i}"))]);
        Assert.Equal(Enumerable.Range(0, LinkRules.MaxPerRequest).Select(i => $"w{i}"), links.Select(l => l.Workflow.WorkflowId));
    }
}
