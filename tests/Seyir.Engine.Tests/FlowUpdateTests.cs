using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
using Microsoft.Extensions.Time.Testing;
using Seyir.Core;
using Seyir.Core.Cells;
using Seyir.Core.Flows;
using Seyir.Persistence;
using Seyir.Persistence.Sqlite;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Command.V1;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.Failure.V1;
using Temporalio.Api.Protocol.V1;
using Temporalio.Api.Update.V1;

namespace Seyir.Engine.Tests;

/// <summary>Update'in motordaki yaşamı: kabul, gönderme, sonuçlar, iptaller ve kayıttan okuma (gerçek SQLite store'larıyla).</summary>
public sealed class FlowUpdateTests : IAsyncLifetime
{
    private static readonly CellId Cell = new(1);
    private static readonly RealmId Realm = new(Guid.Parse("7b8c9d0e-1f2a-4b3c-8d4e-5f6a7b8c9d0e"));

    private readonly FakeTimeProvider _time = new(new DateTimeOffset(2026, 11, 28, 9, 0, 0, TimeSpan.Zero));
    private SqliteDatabase _db = null!;
    private CellContext _cell = null!;
    private FlowEngine _engine = null!;

    public async ValueTask InitializeAsync()
    {
        _db = new SqliteDatabase($"Data Source=updates-{Guid.NewGuid():N};Mode=Memory;Cache=Shared");
        await using (var conn = await _db.OpenAsync(Ct))
        await using (var session = new SqliteSchemaSession(conn))
        {
            var runner = new MigrationRunner(SqliteSchema.Steps, TimeProvider.System);
            await runner.MigrateAsync(session, runner.LatestVersion, contractGateOpen: true, Ct);
        }
        _cell = (await CellContext.AcquireAsync(Cell, new SqliteCellLeaseStore(_db), () => FlowCodec.Encode(new CellState()), null, Ct))!;
        _engine = new FlowEngine(_cell, new SqliteFlowStore(_db), new SqliteJournalStore(_db), new FlowEngineOptions
        {
            Time = _time,
            MachineLimits = FlowMachineLimits.Default with { MaxInFlightUpdates = 2 },
        });
    }

    public async ValueTask DisposeAsync()
    {
        await _cell.DisposeAsync();
        await _db.DisposeAsync();
    }

    private async Task<FlowRef> StartAsync()
    {
        var request = new FlowStartRequest(Realm, "order-1", "req-1", "OrderFlow", "orders", Input: null, RunTimeout: null,
            TurnTimeout: TimeSpan.FromSeconds(10), Identity: "client");
        var started = await _engine.StartAsync(request, Ct);
        return new FlowRef(Realm, "order-1", started.RunId);
    }

    private async Task<(long Started, IReadOnlyList<Message>? Messages)> StartTurnAsync(FlowRef flow, string requestId)
    {
        long scheduled = await _engine.ReadAsync(flow, m => m.Info.Turn.ScheduledEventId, Ct);
        Assert.Equal(FlowCallStatus.Ok, (await _engine.UpdateAsync(flow, (m, now) => m.RecordTurnStarted(scheduled, requestId, "worker", now), Ct)).Status);
        long started = await _engine.ReadAsync(flow, m => m.Info.Turn.StartedEventId, Ct);
        return (started, _engine.SendUpdates(flow, started));
    }

    /// <summary>İlk turn'ü bir timer'la bitirir: bekleyen turn kalmaz.</summary>
    private async Task<FlowRef> IdleAsync()
    {
        var flow = await StartAsync();
        var (started, _) = await StartTurnAsync(flow, "poll-1");
        await CompleteAsync(flow, started, [Timer()]);
        return flow;
    }

    private static Request UpdateRequest(string id) => new()
    {
        Meta = new Meta { UpdateId = id, Identity = "client" },
        Input = new Input { Name = "SetName", Args = new Payloads() },
    };

    private static Command Timer() => new()
    {
        CommandType = CommandType.StartTimer,
        StartTimerCommandAttributes = new StartTimerCommandAttributes { TimerId = Guid.NewGuid().ToString("N"), StartToFireTimeout = Duration.FromTimeSpan(TimeSpan.FromHours(1)) },
    };

    private static Message Accept(string id) => new()
    {
        Id = $"{id}/accept",
        ProtocolInstanceId = id,
        Body = Any.Pack(new Acceptance { AcceptedRequestMessageId = FlowMachine.UpdateRequestMessageId(id), AcceptedRequestSequencingEventId = 4 }),
    };

    private static Message Respond(string id, string text) => new()
    {
        Id = $"{id}/complete",
        ProtocolInstanceId = id,
        Body = Any.Pack(new Response
        {
            Meta = new Meta { UpdateId = id },
            Outcome = new Outcome { Success = new Payloads { Payloads_ = { new Payload { Data = ByteString.CopyFromUtf8(text) } } } },
        }),
    };

    private static Message Reject(string id) => new()
    {
        Id = $"{id}/reject",
        ProtocolInstanceId = id,
        Body = Any.Pack(new Rejection { Failure = new Failure { Message = "olmaz" } }),
    };

    private async Task CompleteAsync(FlowRef flow, long started, IReadOnlyList<Command> commands, params Message[] messages) =>
        Assert.Equal(FlowCallStatus.Ok, (await _engine.CompleteTurnAsync(flow, started, new TurnCompletion(commands, "worker") { Messages = messages }, null, Ct)).Status);

    private async Task<FlowUpdate> AdmitAsync(FlowRef flow, string id)
    {
        var admission = await _engine.AdmitUpdateAsync(flow, UpdateRequest(id), null, Ct);
        Assert.Equal(UpdateAdmissionKind.Pending, admission.Kind);
        return admission.Update!;
    }

    [Fact]
    public async Task Update_opens_a_turn_rides_it_and_completes_with_the_runner_response()
    {
        var flow = await IdleAsync();
        var update = await AdmitAsync(flow, "u1");
        Assert.NotNull(await _engine.ReadAsync(flow, m => m.Info.Turn, Ct)); // turn açıldı

        var (started, messages) = await StartTurnAsync(flow, "poll-2");
        var sent = Assert.Single(messages!);
        Assert.Equal(("u1/request", "u1", started - 1), (sent.Id, sent.ProtocolInstanceId, sent.EventId));
        Assert.Equal("SetName", sent.Body.Unpack<Request>().Input.Name);

        // Aynı kimlikle gelen istek aynı update'e bağlanır.
        Assert.Same(update, (await _engine.AdmitUpdateAsync(flow, UpdateRequest("u1"), null, Ct)).Update);

        await CompleteAsync(flow, started, [], Accept("u1"), Respond("u1", "tamam"));
        Assert.Null(await update.Accepted);
        Assert.Equal("tamam", (await update.Outcome).Success.Payloads_[0].Data.ToStringUtf8());

        // Tamamlanmış update yeniden sorulunca kaydından okunur.
        var again = await _engine.AdmitUpdateAsync(flow, UpdateRequest("u1"), null, Ct);
        Assert.Equal(UpdateAdmissionKind.Recorded, again.Kind);
        Assert.Equal("tamam", (await _engine.ReadUpdateOutcomeAsync(flow, again.Record!, Ct))!.Success.Payloads_[0].Data.ToStringUtf8());
    }

    [Fact]
    public async Task Rejected_and_ignored_updates_end_with_a_rejection_and_leave_no_record()
    {
        var flow = await IdleAsync();
        var rejected = await AdmitAsync(flow, "u1");
        var ignored = await AdmitAsync(flow, "u2");
        Assert.Equal(UpdateAdmissionKind.InFlightLimit, (await _engine.AdmitUpdateAsync(flow, UpdateRequest("u3"), null, Ct)).Kind);

        var (started, messages) = await StartTurnAsync(flow, "poll-2");
        Assert.Equal(2, messages!.Count);
        await CompleteAsync(flow, started, [Timer()], Reject("u1"));

        Assert.Equal("olmaz", (await rejected.Accepted)!.Message);
        Assert.Equal("olmaz", (await rejected.Outcome).Failure.Message);
        Assert.Equal("UnprocessedUpdate", (await ignored.Outcome).Failure.ApplicationFailureInfo.Type); // runner görmezden geldi
        Assert.Equal(0, await _engine.ReadAsync(flow, m => m.Updates.Count, Ct));
        Assert.Equal(UpdateAdmissionKind.Pending, (await _engine.AdmitUpdateAsync(flow, UpdateRequest("u3"), null, Ct)).Kind);
    }

    [Fact]
    public async Task Update_arriving_during_a_turn_rides_the_next_turn()
    {
        var flow = await StartAsync();
        var (started, none) = await StartTurnAsync(flow, "poll-1");
        Assert.Null(none);
        var update = await AdmitAsync(flow, "u1"); // turn çalışırken: o turn'e eklenmez

        await CompleteAsync(flow, started, [Timer()]);
        Assert.False(update.Accepted.IsCompleted);
        var (next, messages) = await StartTurnAsync(flow, "poll-2"); // tamamlanma yeni turn açtı
        Assert.Equal("u1", Assert.Single(messages!).ProtocolInstanceId);
        await CompleteAsync(flow, next, [], Accept("u1"));
        Assert.Null(await update.Accepted);
        Assert.False(update.Outcome.IsCompleted);
    }

    [Fact]
    public async Task Update_on_a_failed_or_timed_out_turn_is_sent_again_with_the_next_attempt()
    {
        var flow = await IdleAsync();
        var update = await AdmitAsync(flow, "u1");
        var (started, _) = await StartTurnAsync(flow, "poll-2");
        Assert.Equal(FlowCallStatus.Ok, (await _engine.UpdateAsync(flow, (m, now) =>
            m.FailTurnByRunner(started, WorkflowTaskFailedCause.WorkflowWorkerUnhandledFailure, null, "worker", now), Ct)).Status);
        Assert.False(update.Accepted.IsCompleted); // Temporal: runner'ın bildirdiği hata update'i bitirmez

        var (retried, messages) = await StartTurnAsync(flow, "poll-3");
        Assert.Equal("u1", Assert.Single(messages!).ProtocolInstanceId);
        await CompleteAsync(flow, retried, [], Accept("u1"), Respond("u1", "ikinci"));
        Assert.Equal("ikinci", (await update.Outcome).Success.Payloads_[0].Data.ToStringUtf8());
    }

    [Fact]
    public async Task Turn_rejected_by_the_server_aborts_the_updates_it_carried()
    {
        var flow = await IdleAsync();
        var update = await AdmitAsync(flow, "u1");
        var (started, _) = await StartTurnAsync(flow, "poll-2");
        var bad = new TurnCompletion([new Command { CommandType = CommandType.StartTimer, StartTimerCommandAttributes = new() }], "worker");
        Assert.Equal(FlowCallStatus.Rejected, (await _engine.CompleteTurnAsync(flow, started, bad, null, Ct)).Status);
        Assert.Equal(FlowUpdateAbort.TurnFailed, (await Assert.ThrowsAsync<FlowUpdateAbortedException>(() => update.Accepted)).Reason);
    }

    [Fact]
    public async Task Terminate_existing_closes_pending_updates_instead_of_moving_them_to_the_new_workflow()
    {
        var flow = await IdleAsync();
        var update = await AdmitAsync(flow, "u1");
        var restart = new FlowStartRequest(Realm, "order-1", "req-2", "OtherFlow", "orders", Input: null, RunTimeout: null,
            TurnTimeout: TimeSpan.FromSeconds(10), Identity: "client") { ConflictPolicy = WorkflowIdConflictPolicy.TerminateExisting };
        Assert.Equal(FlowCallStatus.Ok, (await _engine.StartAsync(restart, Ct)).Status);
        Assert.Equal(FlowUpdateAbort.Closed, (await Assert.ThrowsAsync<FlowUpdateAbortedException>(() => update.Accepted)).Reason);
    }

    [Fact]
    public async Task Pending_update_payloads_are_limited_per_run()
    {
        var engine = new FlowEngine(_cell, new SqliteFlowStore(_db), new SqliteJournalStore(_db), new FlowEngineOptions
        {
            Time = _time,
            MachineLimits = FlowMachineLimits.Default with { MaxInFlightUpdateBytes = 200 },
        });
        var request = new FlowStartRequest(Realm, "big-1", "req-big", "OrderFlow", "orders", Input: null, RunTimeout: null,
            TurnTimeout: TimeSpan.FromSeconds(10), Identity: "client");
        var flow = new FlowRef(Realm, "big-1", (await engine.StartAsync(request, Ct)).RunId);
        var big = UpdateRequest("u1");
        big.Input.Args = new Payloads { Payloads_ = { new Payload { Data = ByteString.CopyFrom(new byte[300]) } } };
        Assert.Equal(UpdateAdmissionKind.InFlightSizeLimit, (await engine.AdmitUpdateAsync(flow, big, null, Ct)).Kind);
    }

    [Fact]
    public async Task Closing_the_run_aborts_pending_updates_and_fails_accepted_ones()
    {
        var flow = await IdleAsync();
        var accepted = await AdmitAsync(flow, "u1");
        var (started, _) = await StartTurnAsync(flow, "poll-2");
        await CompleteAsync(flow, started, [Timer()], Accept("u1"));
        await accepted.Accepted;
        var pending = await AdmitAsync(flow, "u2"); // turn yok: yeni turn açar ama run kapanıyor

        Assert.Equal(FlowCallStatus.Ok, (await _engine.UpdateAsync(flow, (m, now) => m.Terminate("bitti", null, "client", now), Ct)).Status);
        Assert.Equal("AcceptedUpdateCompletedWorkflow", (await accepted.Outcome).Failure.ApplicationFailureInfo.Type);
        Assert.Equal(FlowUpdateAbort.Closed, (await Assert.ThrowsAsync<FlowUpdateAbortedException>(() => pending.Outcome)).Reason);

        // Kapanmış run: kabul edilmiş update'in kaydı Temporal'daki hatayı verir, yenisi reddedilir.
        var found = await _engine.FindUpdateAsync(flow, "u1", Ct);
        Assert.True(found is { Kind: UpdateAdmissionKind.Recorded, RunClosed: true });
        Assert.Equal("AcceptedUpdateCompletedWorkflow", (await _engine.ReadUpdateOutcomeAsync(flow, found.Record!, Ct))!.Failure.ApplicationFailureInfo.Type);
        Assert.Equal(UpdateAdmissionKind.Closed, (await _engine.AdmitUpdateAsync(flow, UpdateRequest("u3"), null, Ct)).Kind);
    }

    [Fact]
    public async Task Continue_as_new_hands_unseen_updates_back_for_the_next_run()
    {
        var flow = await IdleAsync();
        var update = await AdmitAsync(flow, "u1");
        var (started, _) = await StartTurnAsync(flow, "poll-2");
        var continueAsNew = new Command
        {
            CommandType = CommandType.ContinueAsNewWorkflowExecution,
            ContinueAsNewWorkflowExecutionCommandAttributes = new ContinueAsNewWorkflowExecutionCommandAttributes
            {
                WorkflowType = new WorkflowType { Name = "OrderFlow" },
                TaskQueue = new Temporalio.Api.TaskQueue.V1.TaskQueue { Name = "orders" },
            },
        };
        await CompleteAsync(flow, started, [continueAsNew]);
        Assert.Equal(FlowUpdateAbort.Continuing, (await Assert.ThrowsAsync<FlowUpdateAbortedException>(() => update.Accepted)).Reason);
    }

    [Fact]
    public async Task Accepted_update_survives_a_cold_engine_and_released_engine_clears_waiters()
    {
        var flow = await IdleAsync();
        var update = await AdmitAsync(flow, "u1");
        var (started, _) = await StartTurnAsync(flow, "poll-2");
        await CompleteAsync(flow, started, [Timer()], Accept("u1"));

        _engine.ReleaseUpdates();
        Assert.Equal(FlowUpdateAbort.Cleared, (await Assert.ThrowsAsync<FlowUpdateAbortedException>(() => update.Outcome)).Reason);
        Assert.Null(await update.Accepted); // kabul edilmişti

        // Yeni sahip: kabul edilmiş update'in sonucu beklenebilir, sonraki turn'de gelir.
        var cold = new FlowEngine(_cell, new SqliteFlowStore(_db), new SqliteJournalStore(_db), new FlowEngineOptions { Time = _time });
        var found = await cold.FindUpdateAsync(flow, "u1", Ct);
        Assert.Equal((UpdateAdmissionKind.Pending, FlowUpdateStage.Accepted), (found.Kind, found.Update!.Stage));
        Assert.Equal(FlowCallStatus.Ok, (await cold.UpdateAsync(flow, (m, now) => m.Signal("dürt", null, null, "client", "sig-1", now), Ct)).Status);
        long scheduled = await cold.ReadAsync(flow, m => m.Info.Turn.ScheduledEventId, Ct);
        Assert.Equal(FlowCallStatus.Ok, (await cold.UpdateAsync(flow, (m, now) => m.RecordTurnStarted(scheduled, "poll-3", "worker", now), Ct)).Status);
        long next = await cold.ReadAsync(flow, m => m.Info.Turn.StartedEventId, Ct);
        Assert.Null(cold.SendUpdates(flow, next)); // kabul edilmiş update yeniden gönderilmez
        Assert.Equal(FlowCallStatus.Ok, (await cold.CompleteTurnAsync(flow, next, new TurnCompletion([], "worker") { Messages = [Respond("u1", "geç")] }, null, Ct)).Status);
        Assert.Equal("geç", (await found.Update.Outcome).Success.Payloads_[0].Data.ToStringUtf8());
    }

    [Fact]
    public async Task Rejected_update_on_an_idle_run_leaves_no_trace_in_history()
    {
        var flow = await IdleAsync();
        int before = (await _engine.ReadHistoryAsync(flow, 1, Ct))!.Count;
        var update = await AdmitAsync(flow, "u1");
        Assert.True(await _engine.ReadAsync(flow, m => m.HasSpeculativeTurn, Ct)); // spekülatif: yalnızca bellekte

        var (started, messages) = await StartTurnAsync(flow, "poll-2");
        Assert.Single(messages!);
        // Önceki turn'ün timer olayı bu turn'le gönderildi: worker aynı olayları yeniden alabiliyorsa turn atılır.
        var completed = await _engine.CompleteTurnAsync(flow, started,
            new TurnCompletion([], "worker") { Messages = [Reject("u1")], DiscardSpeculativeWithEvents = true }, null, Ct);
        Assert.Equal(FlowCallStatus.Ok, completed.Status);
        Assert.Equal(3, completed.ResetHistoryEventId); // worker son tamamlanan turn'e geri döner

        Assert.Equal("olmaz", (await update.Outcome).Failure.Message);
        Assert.Equal(before, (await _engine.ReadHistoryAsync(flow, 1, Ct))!.Count);
        var cold = new FlowEngine(_cell, new SqliteFlowStore(_db), new SqliteJournalStore(_db), new FlowEngineOptions { Time = _time });
        Assert.Null(await cold.ReadAsync(flow, m => m.Info.Turn, Ct)); // kalıcı kayıtta turn yok
    }

    [Fact]
    public async Task Speculative_turn_that_is_never_started_times_out_into_a_normal_turn()
    {
        var flow = await IdleAsync();
        await AdmitAsync(flow, "u1");
        long scheduled = await _engine.ReadAsync(flow, m => m.Info.Turn.ScheduledEventId, Ct);
        _time.Advance(FlowMachine.SpeculativeScheduleToStart); // bellekteki zamanlayıcı
        for (int i = 0; i < 200 && await _engine.ReadAsync(flow, m => m.HasSpeculativeTurn, Ct); i++)
        {
            await Task.Delay(10, Ct);
        }
        Assert.False(await _engine.ReadAsync(flow, m => m.HasSpeculativeTurn, Ct));
        var history = (await _engine.ReadHistoryAsync(flow, 1, Ct))!;
        Assert.Equal((scheduled, EventType.WorkflowTaskScheduled), (history[^3].EventId, history[^3].EventType));
        Assert.Equal(EventType.WorkflowTaskTimedOut, history[^2].EventType);
        Assert.Equal(EventType.WorkflowTaskScheduled, history[^1].EventType);
        var (_, messages) = await StartTurnAsync(flow, "poll-2"); // update normal turn'le gider
        Assert.Single(messages!);
    }
}
