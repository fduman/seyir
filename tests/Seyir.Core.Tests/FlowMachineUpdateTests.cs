using Google.Protobuf.WellKnownTypes;
using Seyir.Core.Flows;
using Temporalio.Api.Command.V1;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.Failure.V1;
using Temporalio.Api.Protocol.V1;
using Temporalio.Api.Update.V1;

namespace Seyir.Core.Tests;

/// <summary>Update mesajları: kabul, ret, sonuç, sıralama ve doğrulama (Temporal semantiği, normal turn).</summary>
public sealed class FlowMachineUpdateTests
{
    private static readonly DateTimeOffset T0 = new(2026, 11, 28, 9, 0, 0, TimeSpan.Zero);
    private static readonly RealmId Realm = RealmNames.IdOf("default");

    private static FlowMachine Running(TimeSpan? delay = null)
    {
        var request = new FlowStartRequest(Realm, "order-1", "req-1", "OrderFlow", "orders", null, null, TimeSpan.FromSeconds(10), "client")
        {
            FirstTurnDelay = delay,
        };
        var m = FlowMachine.Start(request, Guid.NewGuid(), Guid.NewGuid(), T0);
        if (delay is null)
        {
            StartTurn(m);
        }
        m.TakeChanges();
        return m;
    }

    private static void StartTurn(FlowMachine m) =>
        Assert.Equal(FlowOpResult.Ok, m.RecordTurnStarted(m.Info.Turn.ScheduledEventId, $"poll-{m.Info.Turn.ScheduledEventId}", "worker", T0));

    private static Request UpdateRequest(string id) => new()
    {
        Meta = new Meta { UpdateId = id, Identity = "client" },
        Input = new Input { Name = "SetName", Args = new Payloads() },
    };

    private static Message Msg(string id, Google.Protobuf.IMessage body) => new() { Id = id, ProtocolInstanceId = UpdateIdOf(id), Body = Any.Pack(body) };

    private static string UpdateIdOf(string messageId) => messageId.Split('/')[0];

    private static Message Accept(string updateId, Request? withRequest = null) => Msg($"{updateId}/accept", new Acceptance
    {
        AcceptedRequestMessageId = FlowMachine.UpdateRequestMessageId(updateId),
        AcceptedRequestSequencingEventId = 2,
        AcceptedRequest = withRequest,
    });

    private static Message Reject(string updateId) => Msg($"{updateId}/reject", new Rejection
    {
        RejectedRequestMessageId = FlowMachine.UpdateRequestMessageId(updateId),
        Failure = new Failure { Message = "geçersiz ad" },
    });

    private static Message Respond(string updateId, string result) => Msg($"{updateId}/complete", new Response
    {
        Meta = new Meta { UpdateId = updateId },
        Outcome = new Outcome { Success = new Payloads { Payloads_ = { new Payload { Data = Google.Protobuf.ByteString.CopyFromUtf8(result) } } } },
    });

    private static Command Protocol(Message m) => new()
    {
        CommandType = CommandType.ProtocolMessage,
        ProtocolMessageCommandAttributes = new ProtocolMessageCommandAttributes { MessageId = m.Id },
    };

    private static Command Timer() => new()
    {
        CommandType = CommandType.StartTimer,
        StartTimerCommandAttributes = new StartTimerCommandAttributes { TimerId = "t1", StartToFireTimeout = Duration.FromTimeSpan(TimeSpan.FromHours(1)) },
    };

    private static FlowOpResult Complete(FlowMachine m, IReadOnlyList<Command> commands, IReadOnlyList<Message> messages, params string[] inFlight) =>
        m.CompleteTurn(m.Info.Turn.StartedEventId, new TurnCompletion(commands, "worker")
        {
            Messages = messages,
            InFlightUpdates = inFlight.ToDictionary(id => id, UpdateRequest),
        }, T0);

    [Fact]
    public void Accepted_and_completed_update_writes_both_events_at_the_protocol_command_positions()
    {
        var m = Running();
        var accept = Accept("u1");
        var respond = Respond("u1", "tamam");
        Assert.Equal(FlowOpResult.Ok, Complete(m, [Protocol(accept), Timer(), Protocol(respond)], [accept, respond], "u1"));

        var events = m.TakeChanges().Events;
        Assert.Equal(new[] { EventType.WorkflowTaskCompleted, EventType.WorkflowExecutionUpdateAccepted, EventType.TimerStarted, EventType.WorkflowExecutionUpdateCompleted },
            events.Select(e => e.EventType));
        var accepted = events[1].WorkflowExecutionUpdateAcceptedEventAttributes;
        Assert.Equal(("u1", "u1/request", 2L, "SetName"), (accepted.ProtocolInstanceId, accepted.AcceptedRequestMessageId,
            accepted.AcceptedRequestSequencingEventId, accepted.AcceptedRequest.Input.Name));
        var completed = events[3].WorkflowExecutionUpdateCompletedEventAttributes;
        Assert.Equal((events[1].EventId, "tamam"), (completed.AcceptedEventId, completed.Outcome.Success.Payloads_[0].Data.ToStringUtf8()));

        var record = m.Updates["u1"];
        Assert.Equal((events[1].EventId, events[3].EventId, events[0].EventId), (record.AcceptedEventId, record.CompletedEventId, record.CompletedBatchId));
        Assert.Equal(new[] { UpdateMessageKind.Accepted, UpdateMessageKind.Completed }, m.LastUpdateOutcomes.Select(o => o.Kind));
    }

    [Fact]
    public void Messages_without_commands_are_processed_after_the_commands_and_a_rejection_writes_nothing()
    {
        var m = Running();
        Assert.Equal(FlowOpResult.Ok, Complete(m, [Timer()], [Accept("u1"), Reject("u2")], "u1", "u2"));
        var events = m.TakeChanges().Events;
        Assert.Equal(new[] { EventType.WorkflowTaskCompleted, EventType.TimerStarted, EventType.WorkflowExecutionUpdateAccepted },
            events.Select(e => e.EventType));
        Assert.False(m.Updates.ContainsKey("u2"));
        var rejected = m.LastUpdateOutcomes.Single(o => o.Kind == UpdateMessageKind.Rejected);
        Assert.Equal(("u2", "geçersiz ad"), (rejected.UpdateId, rejected.Rejection!.Message));

        // Kabul edilmiş update sonraki turn'de tamamlanır.
        Assert.Equal(FlowOpResult.Ok, m.Signal("dürt", null, null, "client", "sig-1", T0)); // yeni turn açar
        StartTurn(m);
        m.TakeChanges();
        Assert.Equal(FlowOpResult.Ok, Complete(m, [], [Respond("u1", "sonra")]));
        Assert.Contains(m.TakeChanges().Events, e => e.EventType == EventType.WorkflowExecutionUpdateCompleted);
    }

    [Theory]
    [InlineData("unknown")]
    [InlineData("response-before-accept")]
    [InlineData("absent-message")]
    [InlineData("double-accept")]
    [InlineData("unsupported-body")]
    public void Invalid_update_messages_fail_the_turn(string kind)
    {
        var m = Running();
        var (commands, messages, inFlight) = kind switch
        {
            "unknown" => ((Command[])[], (Message[])[Accept("ghost")], (string[])[]),
            "response-before-accept" => ([], [Respond("u1", "x")], ["u1"]),
            "absent-message" => ([Protocol(Accept("u1"))], [], ["u1"]),
            "double-accept" => ([], [Accept("u1"), Msg("u1/again", new Acceptance { AcceptedRequestMessageId = "u1/request", AcceptedRequestSequencingEventId = 2 })], ["u1"]),
            _ => ([], [Msg("u1/odd", new Payload())], ["u1"]),
        };
        Assert.Equal(FlowOpResult.Rejected, Complete(m, commands, messages, inFlight));
        Assert.Equal(WorkflowTaskFailedCause.BadUpdateWorkflowExecutionMessage, m.LastRejection!.Value.Cause);
        Assert.Empty(m.Updates);
    }

    [Fact]
    public void Acceptance_carrying_its_request_resurrects_an_update_the_server_forgot()
    {
        var m = Running();
        Assert.Equal(FlowOpResult.Ok, Complete(m, [], [Accept("u1", UpdateRequest("u1"))]));
        var accepted = m.TakeChanges().Events.Single(e => e.EventType == EventType.WorkflowExecutionUpdateAccepted);
        Assert.Equal("SetName", accepted.WorkflowExecutionUpdateAcceptedEventAttributes.AcceptedRequest.Input.Name);
    }

    [Fact]
    public void Update_turn_is_opened_only_when_no_turn_is_pending_and_the_first_turn_is_not_delayed()
    {
        var m = Running();
        Assert.Equal(FlowOpResult.Stale, m.RequestTurnForUpdate(T0)); // turn çalışıyor
        Assert.Equal(FlowOpResult.Ok, Complete(m, [Timer()], []));
        m.TakeChanges();
        Assert.Equal(FlowOpResult.Ok, m.RequestTurnForUpdate(T0));
        Assert.True(m.HasSpeculativeTurn); // bekleyen iş yok: spekülatif, yazısız
        Assert.Same(FlowChanges.None, m.TakeChanges());

        var delayed = Running(TimeSpan.FromHours(1));
        Assert.Equal(FlowOpResult.Stale, delayed.RequestTurnForUpdate(T0)); // update ilk turn'le gider
    }

    [Fact]
    public void Unsent_updates_open_the_next_turn_and_closing_skips_late_acceptances()
    {
        var m = Running();
        var completion = new TurnCompletion([Timer()], "worker") { HasPendingUpdates = true };
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(m.Info.Turn.StartedEventId, completion, T0));
        Assert.Equal(EventType.TimerStarted, m.TakeChanges().Events[^1].EventType); // yeni turn yazıya girmez
        m.OpenSpeculativeAfterCommit(T0); // motor yazıdan sonra açar
        Assert.True(m.HasSpeculativeTurn);

        StartTurn(m);
        m.TakeChanges();
        var close = new Command { CommandType = CommandType.CompleteWorkflowExecution, CompleteWorkflowExecutionCommandAttributes = new() };
        Assert.Equal(FlowOpResult.Ok, Complete(m, [close], [Accept("u1")], "u1"));
        Assert.DoesNotContain(m.TakeChanges().Events, e => e.EventType == EventType.WorkflowExecutionUpdateAccepted);
        Assert.Empty(m.Updates);
    }
}
