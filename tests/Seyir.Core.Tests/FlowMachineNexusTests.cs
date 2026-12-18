using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
using Seyir.Core.Flows;
using Seyir.Core.Nexus;
using Seyir.Core.Queues;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Command.V1;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.Failure.V1;

namespace Seyir.Core.Tests;

/// <summary>Workflow'un Nexus işlemleri: komut, çağrı kaydı, sonuç, yeniden deneme, süreler (Temporal semantiği).</summary>
public sealed class FlowMachineNexusTests
{
    private static readonly DateTimeOffset T0 = new(2026, 12, 16, 9, 0, 0, TimeSpan.Zero);
    private static readonly RealmId Realm = RealmNames.IdOf("orders-ns");
    private static readonly Guid EndpointId = Guid.Parse("0197a000-0000-7000-8000-000000000001");
    private static readonly Dictionary<string, Guid> Endpoints = new() { ["payments"] = EndpointId };

    private static FlowMachine Running(FlowMachineLimits? limits = null, TimeSpan? runTimeout = null)
    {
        var request = new FlowStartRequest(Realm, "caller", "req-1", "CallerFlow", "orders", null, runTimeout, TimeSpan.FromSeconds(10), "client")
        {
            RealmName = "orders-ns",
        };
        var m = FlowMachine.Start(request, Guid.NewGuid(), Guid.NewGuid(), T0, limits);
        StartTurn(m);
        m.TakeChanges();
        return m;
    }

    private static void StartTurn(FlowMachine m) =>
        Assert.Equal(FlowOpResult.Ok, m.RecordTurnStarted(m.Info.Turn.ScheduledEventId, $"poll-{m.Info.Turn.ScheduledEventId}", "worker", T0));

    private static Command Schedule(Action<ScheduleNexusOperationCommandAttributes>? edit = null)
    {
        var attributes = new ScheduleNexusOperationCommandAttributes
        {
            Endpoint = "payments",
            Service = "Payments",
            Operation = "charge",
            Input = new Payload { Data = ByteString.CopyFromUtf8("42") },
            NexusHeader = { ["Trace-Id"] = "abc" },
        };
        edit?.Invoke(attributes);
        return new Command { CommandType = CommandType.ScheduleNexusOperation, ScheduleNexusOperationCommandAttributes = attributes };
    }

    private static FlowOpResult Complete(FlowMachine m, params Command[] commands) =>
        m.CompleteTurn(m.Info.Turn.StartedEventId, new TurnCompletion(commands, "worker") { NexusEndpoints = Endpoints }, T0);

    private static OutboundRecord Call(FlowChanges changes) =>
        (OutboundRecord)changes.Tasks.Single(t => t.Kind == CellQueueKind.Outbound).Record;

    private static (NexusOperationInfo Operation, OutboundRecord Call) Scheduled(FlowMachine m, Action<ScheduleNexusOperationCommandAttributes>? edit = null)
    {
        Assert.Equal(FlowOpResult.Ok, Complete(m, Schedule(edit)));
        return (m.NexusOperations.Values.Single(), Call(m.TakeChanges()));
    }

    private static List<AlarmRecord> Alarms(FlowChanges changes) =>
        [.. changes.Tasks.Where(t => t.Kind == CellQueueKind.Alarm).Select(t => (AlarmRecord)t.Record)];

    /// <summary>Yeni bir turn doğurur.</summary>
    private static void SignalNow(FlowMachine m) => Assert.Equal(FlowOpResult.Ok, m.Signal("go", null, null, "client", "s-1", T0));

    private static Failure Busy => NexusFailures.HandlerFailure("UNAVAILABLE", "meşgul");

    [Fact]
    public void Schedule_writes_the_event_the_pending_operation_the_call_and_the_timeouts()
    {
        var m = Running(runTimeout: TimeSpan.FromMinutes(10));
        Assert.Equal(FlowOpResult.Ok, Complete(m, Schedule(a =>
        {
            a.ScheduleToCloseTimeout = Duration.FromTimeSpan(TimeSpan.FromHours(1)); // run süresine kırpılır
            a.ScheduleToStartTimeout = Duration.FromTimeSpan(TimeSpan.FromMinutes(1));
            a.StartToCloseTimeout = Duration.FromTimeSpan(TimeSpan.FromMinutes(30)); // toplam süreye kırpılır
        })));
        var changes = m.TakeChanges();

        var e = changes.Events.Single(x => x.EventType == EventType.NexusOperationScheduled);
        var a = e.NexusOperationScheduledEventAttributes;
        Assert.Equal(("payments", EndpointId.ToString(), "Payments", "charge"), (a.Endpoint, a.EndpointId, a.Service, a.Operation));
        Assert.Equal("abc", a.NexusHeader["trace-id"]);
        Assert.Equal(TimeSpan.FromMinutes(10), a.ScheduleToCloseTimeout.ToTimeSpan());
        Assert.Equal(TimeSpan.FromMinutes(1), a.ScheduleToStartTimeout.ToTimeSpan());
        Assert.Equal(TimeSpan.FromMinutes(10), a.StartToCloseTimeout.ToTimeSpan());
        Assert.Equal(32, a.RequestId.Length);

        var operation = m.NexusOperations[e.EventId];
        Assert.Equal((NexusOperationState.Scheduled, 1, a.RequestId), (operation.State, operation.Attempt, operation.RequestId));
        Assert.Equal(changes.Events[0].EventId, operation.ScheduledEventBatchId);
        Assert.Equal([e.EventId], changes.UpsertNexusOperations);
        var call = Call(changes);
        Assert.Equal((EndpointId.ToString(), e.EventId, 1), (call.EndpointId, call.Start.ScheduledEventId, call.Start.Attempt));
        Assert.Equal([TimeoutType.ScheduleToClose, TimeoutType.ScheduleToStart],
            Alarms(changes).Where(x => x.NexusTimeout is not null).Select(x => (TimeoutType)x.NexusTimeout.TimeoutType));
        Assert.True(((WaitReason)m.Info.WaitReasons).HasFlag(WaitReason.ExternalCall));
        Assert.Equal(0, m.Info.Turn?.ScheduledEventId ?? 0); // zamanlama turn doğurmaz
    }

    [Fact]
    public void Completed_operation_is_recorded_once_and_schedules_a_turn()
    {
        var m = Running();
        var (operation, call) = Scheduled(m);
        var outcome = new NexusCallOutcome.Completed(new Payload { Data = ByteString.CopyFromUtf8("ok") }, [new Link { WorkflowEvent = new() { WorkflowId = "h" } }]);
        Assert.Equal(FlowOpResult.Stale, m.RecordNexusOutcome(call, "başka", outcome, T0));
        Assert.Equal(FlowOpResult.Ok, m.RecordNexusOutcome(call, operation.RequestId, outcome, T0));
        var changes = m.TakeChanges();
        Assert.Equal([EventType.NexusOperationCompleted, EventType.WorkflowTaskScheduled], changes.Events.Select(e => e.EventType));
        Assert.Equal("ok", changes.Events[0].NexusOperationCompletedEventAttributes.Result.Data.ToStringUtf8());
        Assert.Equal("h", changes.Events[0].Links.Single().WorkflowEvent.WorkflowId);
        Assert.Equal([operation.ScheduledEventId], changes.DeleteNexusOperations);
        Assert.Empty(changes.UpsertNexusOperations);
        Assert.Empty(m.NexusOperations);
        Assert.Equal(FlowOpResult.Stale, m.RecordNexusOutcome(call, operation.RequestId, outcome, T0));
    }

    [Fact]
    public void Outcome_arriving_during_a_turn_is_buffered_and_a_second_one_is_stale()
    {
        var m = Running();
        Assert.Equal(FlowOpResult.Ok, Complete(m, Schedule(), new Command
        {
            CommandType = CommandType.StartTimer,
            StartTimerCommandAttributes = new StartTimerCommandAttributes { TimerId = "t", StartToFireTimeout = Duration.FromTimeSpan(TimeSpan.FromSeconds(1)) },
        }));
        var call = Call(m.TakeChanges());
        var operation = m.NexusOperations.Values.Single();
        SignalNow(m);
        StartTurn(m);
        m.TakeChanges();

        Assert.Equal(FlowOpResult.Ok, m.RecordNexusOutcome(call, operation.RequestId, new NexusCallOutcome.Failed(Busy), T0));
        Assert.Equal(FlowOpResult.Stale, m.RecordNexusOutcome(call, operation.RequestId, new NexusCallOutcome.Completed(null, []), T0));
        Assert.DoesNotContain(m.TakeChanges().Events, e => e.EventType == EventType.NexusOperationFailed);
        Assert.Equal(FlowOpResult.Ok, Complete(m));
        Assert.Contains(m.TakeChanges().Events, e => e.EventType == EventType.NexusOperationFailed);
    }

    [Fact]
    public void Failure_names_the_operation_and_keeps_the_cause()
    {
        var m = Running();
        var (operation, call) = Scheduled(m);
        m.RecordNexusOutcome(call, operation.RequestId, new NexusCallOutcome.Failed(new Failure { Message = "kart reddedildi", ApplicationFailureInfo = new() { Type = "Declined" } }), T0);
        var failure = m.TakeChanges().Events[0].NexusOperationFailedEventAttributes.Failure;
        Assert.Equal("nexus operation completed unsuccessfully", failure.Message);
        Assert.Equal(("payments", "Payments", "charge", operation.ScheduledEventId), (failure.NexusOperationExecutionFailureInfo.Endpoint,
            failure.NexusOperationExecutionFailureInfo.Service, failure.NexusOperationExecutionFailureInfo.Operation,
            failure.NexusOperationExecutionFailureInfo.ScheduledEventId));
        Assert.Equal("Declined", failure.Cause.ApplicationFailureInfo.Type);
    }

    [Fact]
    public void Retry_backs_off_then_calls_again_with_the_next_attempt()
    {
        var m = Running();
        var (operation, call) = Scheduled(m);
        Assert.Equal(FlowOpResult.Ok, m.RecordNexusOutcome(call, operation.RequestId, new NexusCallOutcome.Retry(Busy, 1), T0));
        var changes = m.TakeChanges();
        Assert.Empty(changes.Events); // denemeler geçmişe yazılmaz
        Assert.Equal((NexusOperationState.BackingOff, "meşgul"), (operation.State, operation.LastAttemptFailure.Message));
        Assert.Equal(T0.AddSeconds(1), operation.NextAttemptTime.ToDateTimeOffset());
        var alarm = Alarms(changes).Single();
        Assert.Null(m.NexusCallOf(call));

        Assert.Equal(FlowOpResult.Ok, m.FireAlarm(alarm, T0.AddSeconds(1)));
        var second = Call(m.TakeChanges());
        Assert.Equal((2, 0), (second.Start.Attempt, second.DeferAttempt));
        Assert.Equal((NexusOperationState.Scheduled, 2), (operation.State, operation.Attempt));
        Assert.Null(operation.NextAttemptTime);
        Assert.Equal(FlowOpResult.Stale, m.FireAlarm(alarm, T0.AddSeconds(1)));
        Assert.Equal(FlowOpResult.Stale, m.RecordNexusOutcome(call, operation.RequestId, new NexusCallOutcome.Completed(null, []), T0)); // eski deneme
        Assert.Same(operation, m.NexusCallOf(second));
    }

    [Theory]
    [InlineData(1, 1, 1)]
    [InlineData(3, 1, 4)]
    [InlineData(3, 0, 3.2)]
    [InlineData(13, 1, 3600)]
    [InlineData(5000, 1, 3600)]
    public void Retry_delay_doubles_up_to_an_hour(int attempt, double jitter, double seconds) =>
        Assert.Equal(seconds, FlowMachine.NexusRetryDelay(attempt, jitter).TotalSeconds, 3);

    [Fact]
    public void Deferral_postpones_the_same_attempt()
    {
        var m = Running();
        var (operation, call) = Scheduled(m);
        Assert.Equal(FlowOpResult.Ok, m.DeferNexusCall(call, TimeSpan.FromSeconds(5), T0));
        Assert.Equal(FlowOpResult.Stale, m.DeferNexusCall(call, TimeSpan.FromSeconds(5), T0));
        var alarm = Alarms(m.TakeChanges()).Single();
        Assert.Equal(NexusOperationState.Scheduled, operation.State);
        Assert.Null(m.NexusCallOf(call));
        Assert.Equal(FlowOpResult.Ok, m.FireAlarm(alarm, T0.AddSeconds(5)));
        var next = Call(m.TakeChanges());
        Assert.Equal((1, 1), (next.Start.Attempt, next.DeferAttempt));
        Assert.NotNull(m.NexusCallOf(next));
    }

    [Fact]
    public void Async_start_is_recorded_and_start_to_close_timeout_ends_it()
    {
        var m = Running();
        var (operation, call) = Scheduled(m, a =>
        {
            a.ScheduleToStartTimeout = Duration.FromTimeSpan(TimeSpan.FromSeconds(30));
            a.StartToCloseTimeout = Duration.FromTimeSpan(TimeSpan.FromMinutes(1));
        });
        Assert.Equal(FlowOpResult.Ok, m.RecordNexusOutcome(call, operation.RequestId, new NexusCallOutcome.Started("tok", []), T0));
        var changes = m.TakeChanges();
        Assert.Equal("tok", changes.Events[0].NexusOperationStartedEventAttributes.OperationToken);
        Assert.Equal(NexusOperationState.Started, operation.State);
        Assert.Equal(FlowOpResult.Stale, m.RecordNexusOutcome(call, operation.RequestId, new NexusCallOutcome.Completed(null, []), T0));
        Assert.Equal(FlowOpResult.Stale, m.FireAlarm(Timeout(m, operation, TimeoutType.ScheduleToStart), T0.AddSeconds(30)));

        Assert.Equal(FlowOpResult.Ok, m.FireAlarm(Alarms(changes).Single(x => x.NexusTimeout is not null), T0.AddMinutes(1)));
        var failure = m.TakeChanges().Events.Single(e => e.EventType == EventType.NexusOperationTimedOut).NexusOperationTimedOutEventAttributes.Failure;
        Assert.Equal("tok", failure.NexusOperationExecutionFailureInfo.OperationToken);
        Assert.Equal(("operation timed out", TimeoutType.StartToClose), (failure.Cause.Message, failure.Cause.TimeoutFailureInfo.TimeoutType));
    }

    [Theory]
    [InlineData(TimeoutType.ScheduleToStart)]
    [InlineData(TimeoutType.ScheduleToClose)]
    public void Timeouts_end_an_operation_that_is_waiting_to_start(TimeoutType type)
    {
        var m = Running();
        var (operation, call) = Scheduled(m);
        m.RecordNexusOutcome(call, operation.RequestId, new NexusCallOutcome.Retry(Busy, 0), T0);
        var retry = Alarms(m.TakeChanges()).Single();
        Assert.Equal(FlowOpResult.Stale, m.FireAlarm(Timeout(m, operation, TimeoutType.StartToClose), T0));
        Assert.Equal(FlowOpResult.Ok, m.FireAlarm(Timeout(m, operation, type), T0));
        Assert.Equal(type, m.TakeChanges().Events[0].NexusOperationTimedOutEventAttributes.Failure.Cause.TimeoutFailureInfo.TimeoutType);
        Assert.Equal(FlowOpResult.Stale, m.FireAlarm(retry, T0.AddSeconds(1)));
    }

    private static AlarmRecord Timeout(FlowMachine m, NexusOperationInfo operation, TimeoutType type) => new()
    {
        RealmId = m.Info.RealmId, FlowId = m.Info.FlowId, RunId = m.Info.RunId,
        NexusTimeout = new NexusTimeout { ScheduledEventId = operation.ScheduledEventId, TimeoutType = (int)type },
    };

    [Fact]
    public void Closing_the_run_drops_the_operations()
    {
        var m = Running();
        var (operation, call) = Scheduled(m);
        Assert.Equal(FlowOpResult.Ok, m.Terminate("bitti", null, "client", T0));
        var changes = m.TakeChanges();
        Assert.Equal([operation.ScheduledEventId], changes.DeleteNexusOperations);
        Assert.Empty(m.NexusOperations);
        Assert.Equal(FlowOpResult.Closed, m.RecordNexusOutcome(call, operation.RequestId, new NexusCallOutcome.Completed(null, []), T0));
        Assert.Null(m.NexusCallOf(call));
    }

    public static TheoryData<string, string, WorkflowTaskFailedCause> Invalid => new()
    {
        { "endpoint", "endpoint \"yok\" not found", WorkflowTaskFailedCause.BadScheduleNexusOperationAttributes },
        { "service", "ScheduleNexusOperationCommandAttributes.Service exceeds length limit of 1000", WorkflowTaskFailedCause.BadScheduleNexusOperationAttributes },
        { "header", "ScheduleNexusOperationCommandAttributes.NexusHeader contains a disallowed header key: \"request-timeout\"", WorkflowTaskFailedCause.BadScheduleNexusOperationAttributes },
        { "header-size", "ScheduleNexusOperationCommandAttributes.NexusHeader exceeds size limit", WorkflowTaskFailedCause.BadScheduleNexusOperationAttributes },
        { "limit", "workflow has reached the pending nexus operation limit of 1 for this namespace", WorkflowTaskFailedCause.PendingNexusOperationsLimitExceeded },
        { "disabled", "Nexus operations are not enabled on this Seyir cluster yet.", WorkflowTaskFailedCause.FeatureDisabled },
    };

    [Theory]
    [MemberData(nameof(Invalid))]
    public void Invalid_commands_fail_the_turn(string what, string message, WorkflowTaskFailedCause cause)
    {
        var m = Running(FlowMachineLimits.Default with { MaxPendingNexusOperations = 1 });
        var command = Schedule(a =>
        {
            switch (what)
            {
                case "endpoint": a.Endpoint = "yok"; break;
                case "service": a.Service = new string('s', 1_001); break;
                case "header": a.NexusHeader["Request-Timeout"] = "1s"; break;
                case "header-size": a.NexusHeader["x"] = new string('x', 8_192); break;
            }
        });
        Command[] commands = what == "limit" ? [command, Schedule()] : [command];
        m.CompleteTurn(m.Info.Turn.StartedEventId, new TurnCompletion(commands, "worker") { NexusEndpoints = what == "disabled" ? null : Endpoints }, T0);
        var failed = m.TakeChanges().Events.Single(e => e.EventType == EventType.WorkflowTaskFailed).WorkflowTaskFailedEventAttributes;
        Assert.Equal(cause, failed.Cause);
        Assert.Contains(message, failed.Failure.Message, StringComparison.Ordinal);
        Assert.Empty(m.NexusOperations);
    }

    // ------------------------------------------------------------------ iptal

    private static Command Cancel(long scheduledEventId) => new()
    {
        CommandType = CommandType.RequestCancelNexusOperation,
        RequestCancelNexusOperationCommandAttributes = new() { ScheduledEventId = scheduledEventId },
    };

    [Fact]
    public void Operation_scheduled_and_canceled_in_the_same_turn_records_the_request()
    {
        var m = Running();
        long scheduledId = m.Info.Turn.StartedEventId + 2;
        Assert.Equal(FlowOpResult.Ok, Complete(m, Schedule(), Cancel(scheduledId)));
        var changes = m.TakeChanges();
        Assert.Equal([EventType.WorkflowTaskCompleted, EventType.NexusOperationScheduled, EventType.NexusOperationCancelRequested],
            changes.Events.Select(e => e.EventType));
        Assert.Equal(scheduledId, changes.Events[1].EventId);
        Assert.NotNull(m.NexusOperations[scheduledId].Cancellation);
    }

    /// <summary>Başlamış işlem; sıradaki turn de başlamıştır.</summary>
    private static (FlowMachine Machine, NexusOperationInfo Operation) StartedOperation()
    {
        var m = Running();
        var (operation, call) = Scheduled(m);
        Assert.Equal(FlowOpResult.Ok, m.RecordNexusOutcome(call, operation.RequestId, new NexusCallOutcome.Started("tok", []), T0));
        StartTurn(m);
        m.TakeChanges();
        return (m, operation);
    }

    [Fact]
    public void Cancel_of_a_started_operation_is_sent_and_its_delivery_is_reported()
    {
        var (m, operation) = StartedOperation();
        Assert.Equal(FlowOpResult.Ok, Complete(m, Cancel(operation.ScheduledEventId)));
        var changes = m.TakeChanges();
        var requested = changes.Events.Single(e => e.EventType == EventType.NexusOperationCancelRequested);
        Assert.Equal(operation.ScheduledEventId, requested.NexusOperationCancelRequestedEventAttributes.ScheduledEventId);
        var call = Call(changes);
        Assert.Equal((operation.ScheduledEventId, 1), (call.Cancel.ScheduledEventId, call.Cancel.Attempt));
        Assert.Null(m.NexusCallOf(call)); // başlatma çağrısı değildir

        Assert.Equal(FlowOpResult.Stale, m.RecordNexusCancellation(call, "başka", null, null, T0));
        Assert.Equal(FlowOpResult.Ok, m.RecordNexusCancellation(call, operation.RequestId, null, null, T0));
        changes = m.TakeChanges();
        Assert.Equal([EventType.NexusOperationCancelRequestCompleted, EventType.WorkflowTaskScheduled], changes.Events.Select(e => e.EventType));
        var completed = changes.Events[0];
        Assert.True(completed.WorkerMayIgnore);
        Assert.Equal((operation.ScheduledEventId, requested.EventId), (completed.NexusOperationCancelRequestCompletedEventAttributes.ScheduledEventId,
            completed.NexusOperationCancelRequestCompletedEventAttributes.RequestedEventId));
        Assert.Equal(NexusCancellationState.Succeeded, m.NexusOperations.Values.Single().Cancellation.State); // işlem sürüyor
        Assert.Equal(FlowOpResult.Stale, m.RecordNexusCancellation(call, operation.RequestId, null, null, T0));
    }

    [Fact]
    public void Cancel_requested_before_the_start_is_sent_once_the_operation_starts()
    {
        var m = Running();
        var (operation, call) = Scheduled(m);
        SignalNow(m);
        StartTurn(m);
        Assert.Equal(FlowOpResult.Ok, Complete(m, Cancel(operation.ScheduledEventId)));
        Assert.DoesNotContain(m.TakeChanges().Tasks, t => t.Kind == CellQueueKind.Outbound);
        Assert.Equal(FlowOpResult.Ok, m.RecordNexusOutcome(call, operation.RequestId, new NexusCallOutcome.Started("tok", []), T0));
        Assert.Equal(operation.ScheduledEventId, Call(m.TakeChanges()).Cancel.ScheduledEventId);
    }

    [Fact]
    public void Cancel_is_refused_twice_and_for_an_unknown_operation()
    {
        var (m, operation) = StartedOperation();
        long id = operation.ScheduledEventId;
        Assert.Equal(FlowOpResult.Rejected, Complete(m, Cancel(id), Cancel(id)));
        Assert.Equal((WorkflowTaskFailedCause.BadRequestCancelNexusOperationAttributes, $"cancelation was already requested for an operation with scheduled event ID {id}"),
            (m.LastRejection!.Value.Cause, m.LastRejection.Value.Message));
        StartTurn(m);
        Assert.Equal(FlowOpResult.Rejected, Complete(m, Cancel(99)));
        Assert.Equal("requested cancelation for a non-existing or already completed operation with scheduled event ID of 99", m.LastRejection!.Value.Message);
    }

    [Fact]
    public void Cancel_of_an_operation_whose_result_is_buffered_is_written_without_a_call()
    {
        var (m, operation) = StartedOperation();
        Assert.Equal(FlowOpResult.Ok, m.CompleteNexusOperation(new Protocol.Node.DeliverNexusCompletion
        {
            ScheduledEventId = operation.ScheduledEventId, Completed = new(),
        }, operation.RequestId, T0));
        Assert.Equal(FlowOpResult.Ok, Complete(m, Cancel(operation.ScheduledEventId)));
        var changes = m.TakeChanges();
        Assert.Equal([EventType.WorkflowTaskCompleted, EventType.NexusOperationCancelRequested, EventType.NexusOperationCompleted, EventType.WorkflowTaskScheduled],
            changes.Events.Select(e => e.EventType));
        Assert.DoesNotContain(changes.Tasks, t => t.Kind == CellQueueKind.Outbound);
    }

    [Fact]
    public void Cancel_request_backs_off_defers_and_fails_permanently()
    {
        var (m, operation) = StartedOperation();
        Assert.Equal(FlowOpResult.Ok, Complete(m, Cancel(operation.ScheduledEventId)));
        var first = Call(m.TakeChanges());
        Assert.Equal(FlowOpResult.Ok, m.RecordNexusCancellation(first, operation.RequestId, Busy, 1, T0));
        var changes = m.TakeChanges();
        Assert.Empty(changes.Events);
        var retry = Alarms(changes).Single(a => a.NexusRetry is not null);
        Assert.True(retry.NexusRetry.Cancellation);
        Assert.Equal(FlowOpResult.Ok, m.FireAlarm(retry, T0.AddSeconds(1)));
        var second = Call(m.TakeChanges());
        Assert.Equal(2, second.Cancel.Attempt);
        Assert.Equal(FlowOpResult.Stale, m.FireAlarm(retry, T0.AddSeconds(1)));

        Assert.Equal(FlowOpResult.Ok, m.DeferNexusCall(second, TimeSpan.FromSeconds(5), T0));
        Assert.Equal(FlowOpResult.Ok, m.FireAlarm(Alarms(m.TakeChanges()).Single(a => a.NexusRetry is not null), T0.AddSeconds(5)));
        var third = Call(m.TakeChanges());
        Assert.Equal((2, 1), (third.Cancel.Attempt, third.DeferAttempt));

        var failure = NexusFailures.HandlerFailure("NOT_FOUND", "yok");
        Assert.Equal(FlowOpResult.Ok, m.RecordNexusCancellation(third, operation.RequestId, failure, null, T0));
        var failed = m.TakeChanges().Events[0];
        Assert.Equal((EventType.NexusOperationCancelRequestFailed, failure), (failed.EventType, failed.NexusOperationCancelRequestFailedEventAttributes.Failure));
        Assert.Equal(NexusCancellationState.Failed, m.NexusOperations.Values.Single().Cancellation.State);
    }

    // ------------------------------------------------------------------ duraklatma ve gözlem

    [Fact]
    public void Paused_workflow_keeps_calling_and_gets_the_result_when_resumed()
    {
        var m = Running();
        var (operation, call) = Scheduled(m);
        Assert.Equal(FlowOpResult.Ok, m.PauseWorkflow("operator", "bakım", "pause-1", T0));
        Assert.NotNull(m.NexusCallOf(call)); // çağrı durmaz (Temporal ile aynı)
        Assert.Equal(FlowOpResult.Ok, m.RecordNexusOutcome(call, operation.RequestId, new NexusCallOutcome.Completed(null, []), T0));
        Assert.Null(m.Info.Turn);
        Assert.Equal(FlowOpResult.Ok, m.UnpauseWorkflow("operator", "bitti", "unpause-1", T0));
        Assert.NotNull(m.Info.Turn);
    }

    [Fact]
    public void Finished_operations_are_observed_with_their_outcome_and_latencies()
    {
        var m = Running();
        var (operation, call) = Scheduled(m);
        m.TakeObservations();
        Assert.Equal(FlowOpResult.Ok, m.RecordNexusOutcome(call, operation.RequestId, new NexusCallOutcome.Started("tok", []), T0.AddSeconds(2)));
        Assert.Equal(FlowOpResult.Ok, m.CompleteNexusOperation(new Protocol.Node.DeliverNexusCompletion
        {
            ScheduledEventId = operation.ScheduledEventId, Failed = new Failure { Message = "olmadı", ApplicationFailureInfo = new() },
        }, operation.RequestId, T0.AddSeconds(5)));
        m.TakeChanges();
        var seen = m.TakeObservations().Where(o => o.Endpoint is not null).ToList();
        Assert.Equal([FlowObservationKind.NexusStarted, FlowObservationKind.NexusClosed], seen.Select(o => o.Kind));
        Assert.Equal((ActivityResult.Failed, "operation_error", operation.Endpoint, TimeSpan.FromSeconds(3), TimeSpan.FromSeconds(5)),
            (seen[1].Result, seen[1].Reason, seen[1].Endpoint, seen[1].AttemptDuration, seen[1].Total));
    }

    [Fact]
    public void Run_timeout_keeps_a_buffered_result_in_the_history()
    {
        var m = Running(runTimeout: TimeSpan.FromMinutes(1));
        var (operation, call) = Scheduled(m);
        SignalNow(m);
        StartTurn(m);
        m.TakeChanges();
        Assert.Equal(FlowOpResult.Ok, m.RecordNexusOutcome(call, operation.RequestId, new NexusCallOutcome.Completed(null, []), T0));
        Assert.Equal(FlowOpResult.Ok, m.FireAlarm(new AlarmRecord { RunId = m.Info.RunId, RunTimeout = new RunTimeout() }, T0.AddMinutes(1)));
        Assert.Equal([EventType.WorkflowTaskFailed, EventType.NexusOperationCompleted, EventType.WorkflowExecutionTimedOut],
            m.TakeChanges().Events.Select(e => e.EventType));
    }

    [Fact]
    public void Completion_with_an_unknown_outcome_or_an_oversized_token_changes_nothing()
    {
        var m = Running();
        var (operation, _) = Scheduled(m);
        foreach (var completion in new[]
        {
            new Protocol.Node.DeliverNexusCompletion { ScheduledEventId = operation.ScheduledEventId, OperationToken = "tok" },
            new Protocol.Node.DeliverNexusCompletion
            {
                ScheduledEventId = operation.ScheduledEventId, OperationToken = new string('t', NexusOutboundHandler.MaxTokenBytes + 1), Completed = new(),
            },
        })
        {
            Assert.Equal(FlowOpResult.Invalid, m.CompleteNexusOperation(completion, operation.RequestId, T0));
            Assert.Equal("", operation.OperationToken);
            Assert.True(m.TakeChanges().IsEmpty);
        }
    }
}
