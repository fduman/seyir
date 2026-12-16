using Google.Protobuf;
using Microsoft.Extensions.Time.Testing;
using Seyir.Core;
using Seyir.Core.Cells;
using Seyir.Core.Flows;
using Seyir.Core.Nexus;
using Seyir.Core.Queues;
using Seyir.Persistence;
using Seyir.Persistence.Sqlite;
using Seyir.Protocol.Node;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Command.V1;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.Failure.V1;
using Temporalio.Api.History.V1;

namespace Seyir.Engine.Tests;

/// <summary>
/// Tamamlanma geri çağrıları: handler'ın başlattığı workflow bitince sonucunun çağıranın Nexus işlemine ulaşması. Çağıran ve
/// handler aynı cell'de, gerçek SQLite store'larıyla; geri çağrının adresi çağrının taşıdığı gibi kurulur.
/// </summary>
public sealed class NexusCallbackTests : IAsyncLifetime
{
    private static readonly CellId Cell = new(1);
    private static readonly RealmId Realm = new(Guid.Parse("4d1c8f3e-2b7a-4e55-9c0d-6a1b2c3d4e5f"));
    private static readonly Dictionary<string, Guid> Endpoints = new() { ["payments"] = Guid.Parse("0197a000-0000-7000-8000-000000000001") };

    private readonly FakeTimeProvider _time = new(new DateTimeOffset(2026, 12, 16, 9, 0, 0, TimeSpan.Zero));
    private SqliteDatabase _db = null!;
    private SqliteCellQueueStore _queue = null!;
    private CellContext _cell = null!;
    private FlowEngine _engine = null!;
    private Transport _transport = null!;
    private FlowRelayHandler _handler = null!;

    public async ValueTask InitializeAsync()
    {
        _db = new SqliteDatabase($"Data Source=callback-{Guid.NewGuid():N};Mode=Memory;Cache=Shared");
        await using (var conn = await _db.OpenAsync(Ct))
        await using (var session = new SqliteSchemaSession(conn))
        {
            var runner = new MigrationRunner(SqliteSchema.Steps, TimeProvider.System);
            await runner.MigrateAsync(session, runner.LatestVersion, contractGateOpen: true, Ct);
        }
        _queue = new SqliteCellQueueStore(_db);
        _cell = (await CellContext.AcquireAsync(Cell, new SqliteCellLeaseStore(_db), () => FlowCodec.Encode(new CellState()), null, Ct))!;
        NewEngine();
    }

    /// <summary>Önbelleksiz motor: durum store'dan okunur.</summary>
    private void NewEngine()
    {
        _engine = new FlowEngine(_cell, new SqliteFlowStore(_db), new SqliteJournalStore(_db), new FlowEngineOptions { Time = _time });
        _transport = new Transport(_engine);
        _handler = new FlowRelayHandler(_engine, _transport);
    }

    public async ValueTask DisposeAsync()
    {
        await _cell.DisposeAsync();
        await _db.DisposeAsync();
    }

    private sealed class Transport(FlowEngine engine) : IRelayTransport
    {
        public bool Down { get; set; }

        public List<Delivery> Sent { get; } = [];

        public ValueTask<DeliverResponse> DeliverAsync(Delivery delivery, CancellationToken ct)
        {
            if (Down)
            {
                throw new RelayUnavailableException("hedef kapalı");
            }
            Sent.Add(delivery);
            return RelayTarget.ApplyAsync(engine, delivery, ct);
        }
    }

    // ------------------------------------------------------------------ yardımcılar

    private static FlowStartRequest Request(string flowId, string requestId, params Callback[] callbacks) =>
        new(Realm, flowId, requestId, "Flow", "orders", null, null, TimeSpan.FromSeconds(10), "client") { RealmName = "handler-ns", Callbacks = callbacks };

    private async Task<FlowRef> StartAsync(FlowStartRequest request)
    {
        var started = await _engine.StartAsync(request, Ct);
        Assert.Equal(FlowCallStatus.Ok, started.Status);
        return new FlowRef(Realm, request.FlowId, started.RunId);
    }

    private async Task CompleteTurnAsync(FlowRef flow, params Command[] commands)
    {
        long scheduled = await _engine.ReadAsync(flow, m => m.Info.Turn.ScheduledEventId, Ct);
        Assert.Equal(FlowCallStatus.Ok, (await _engine.UpdateAsync(flow, (m, now) => m.RecordTurnStarted(scheduled, $"poll-{scheduled}", "worker", now), Ct)).Status);
        long started = await _engine.ReadAsync(flow, m => m.Info.Turn.StartedEventId, Ct);
        Assert.Equal(FlowCallStatus.Ok, (await _engine.UpdateAsync(flow,
            (m, now) => m.CompleteTurn(started, new TurnCompletion(commands, "worker") { NexusEndpoints = Endpoints }, now), Ct)).Status);
    }

    private static Payload Text(string value) => new() { Data = ByteString.CopyFromUtf8(value) };

    private static Command Finish(string result = "tamam") => new()
    {
        CommandType = CommandType.CompleteWorkflowExecution,
        CompleteWorkflowExecutionCommandAttributes = new() { Result = new Payloads { Payloads_ = { Text(result) } } },
    };

    private static Command ContinueAsNew() =>
        new() { CommandType = CommandType.ContinueAsNewWorkflowExecution, ContinueAsNewWorkflowExecutionCommandAttributes = new() };

    /// <summary>İşlem başlatmış çağıran ve işlemin geri çağrısı (handler'ın SDK'sının koyduğu biçimde).</summary>
    private async Task<(FlowRef Caller, Callback Callback)> CallerAsync(string id = "caller")
    {
        var caller = await StartAsync(Request(id, "req-" + id));
        await CompleteTurnAsync(caller, new Command
        {
            CommandType = CommandType.ScheduleNexusOperation,
            ScheduleNexusOperationCommandAttributes = new() { Endpoint = "payments", Service = "Payments", Operation = "charge" },
        });
        string token = (await _engine.ReadAsync(caller, m => NexusCallbacks.TokenOf(caller, m.NexusOperations.Values.Single()), Ct))!;
        return (caller, new Callback
        {
            Nexus = new() { Url = NexusCallbacks.SystemUrl, Header = { [NexusCallbacks.TokenHeader] = token, ["nexus-operation-token"] = "op-1" } },
        });
    }

    private Task<CompletionCallbackInfo[]> CallbacksAsync(FlowRef flow) =>
        _engine.ReadAsync(flow, m => m.Callbacks.Values.OrderBy(c => c.Index).Select(c => c.Clone()).ToArray(), Ct).AsTask()!;

    private async Task<List<HistoryEvent>> HistoryAsync(FlowRef flow) => [.. (await _engine.ReadHistoryAsync(flow, 1, Ct))!];

    private async Task<List<RelayRecord>> RelayAsync(FlowRef flow) =>
        [.. (await _queue.ReadAsync(Cell, CellQueueKind.Relay, QueueKey.Min, QueueKey.Max, 100, Ct)).Tasks
            .Select(t => FlowCodec.Decode(t.Payload, RelayRecord.Parser)).Where(r => r.RunId == flow.RunId.ToString())];

    private async Task<List<AlarmRecord>> AlarmsAsync(FlowRef flow) =>
        [.. (await _queue.ReadAsync(Cell, CellQueueKind.Alarm, QueueKey.Min, QueueKey.Max, 100, Ct)).Tasks
            .Select(t => FlowCodec.Decode(t.Payload, AlarmRecord.Parser)).Where(r => r.RunId == flow.RunId.ToString())];

    // ------------------------------------------------------------------ testler

    [Fact]
    public async Task Result_of_the_handlers_workflow_finishes_the_callers_operation()
    {
        var (caller, callback) = await CallerAsync();
        var handler = await StartAsync(Request("handler", "req-h", callback));
        Assert.Equal(callback, (await HistoryAsync(handler))[0].WorkflowExecutionStartedEventAttributes.CompletionCallbacks.Single());
        Assert.Equal(CompletionCallbackState.Standby, (await CallbacksAsync(handler)).Single().State);
        Assert.Empty(await RelayAsync(handler));

        await CompleteTurnAsync(handler, Finish());
        var record = Assert.Single(await RelayAsync(handler));
        Assert.Equal((1L, 0L), (record.CallbackIndex, record.InitiatedEventId));
        NewEngine(); // kapanmış run store'dan okunur
        Assert.True(await _handler.HandleAsync(record, Ct));

        // Başlatma çağrısının cevabı henüz yazılmamıştı: başlama olayı sonuçla birlikte yazılır.
        var events = (await HistoryAsync(caller)).TakeLast(3).ToList();
        Assert.Equal([EventType.NexusOperationStarted, EventType.NexusOperationCompleted, EventType.WorkflowTaskScheduled], events.Select(e => e.EventType));
        Assert.Equal("op-1", events[0].NexusOperationStartedEventAttributes.OperationToken);
        var link = events[0].Links.Single().WorkflowEvent;
        Assert.Equal(("handler-ns", "handler", handler.RunId.ToString(), 1L), (link.Namespace, link.WorkflowId, link.RunId, link.EventRef.EventId));
        Assert.Equal("tamam", events[1].NexusOperationCompletedEventAttributes.Result.Data.ToStringUtf8());
        Assert.Empty((await _engine.ReadAsync(caller, m => m.NexusOperations, Ct))!);
        Assert.Equal(CompletionCallbackState.Succeeded, (await CallbacksAsync(handler)).Single().State);

        // Aynı kayıt yeniden işlenirse teslim yok; teslimin kendisi yinelenirse sonuç ikinci kez yazılmaz.
        Assert.True(await _handler.HandleAsync(record, Ct));
        var sent = Assert.Single(_transport.Sent);
        Assert.Equal(DeliverOutcome.NotFound, (await RelayTarget.ApplyAsync(_engine, sent, Ct)).Outcome);
        Assert.Single(await HistoryAsync(caller), e => e.EventType == EventType.NexusOperationCompleted);
    }

    [Fact]
    public async Task Started_operation_gets_only_the_result_and_a_wrong_request_id_is_refused()
    {
        var (caller, callback) = await CallerAsync();
        var (operation, call) = await _engine.ReadAsync(caller, m => (m.NexusOperations.Values.Single().Clone(), new OutboundRecord
        {
            Start = new NexusCall { ScheduledEventId = m.NexusOperations.Values.Single().ScheduledEventId, Attempt = 1 },
        }), Ct);
        await _engine.UpdateAsync(caller, (m, now) => m.RecordNexusOutcome(call, operation.RequestId, new NexusCallOutcome.Started("op-0", []), now), Ct);
        var handler = await StartAsync(Request("handler", "req-h", callback));
        await CompleteTurnAsync(handler, Finish());
        _transport.Down = true;
        var record = (await RelayAsync(handler)).Single();

        var forged = new Delivery
        {
            RealmId = Realm.ToString(), FlowId = caller.FlowId, RunId = caller.RunId.ToString(), RequestId = "tahmin",
            NexusCompletion = new() { ScheduledEventId = operation.ScheduledEventId, Completed = new() },
        };
        Assert.Equal(DeliverOutcome.NotFound, (await RelayTarget.ApplyAsync(_engine, forged, Ct)).Outcome);
        Assert.Single((await _engine.ReadAsync(caller, m => m.NexusOperations, Ct))!);

        _transport.Down = false;
        Assert.True(await _handler.HandleAsync(record, Ct));
        var events = await HistoryAsync(caller);
        Assert.Equal("op-0", events.Single(e => e.EventType == EventType.NexusOperationStarted).NexusOperationStartedEventAttributes.OperationToken);
        Assert.Single(events, e => e.EventType == EventType.NexusOperationCompleted);
    }

    [Fact]
    public async Task Unreachable_caller_is_retried_from_the_closed_run_and_deletion_waits_for_it()
    {
        var (caller, callback) = await CallerAsync();
        var handler = await StartAsync(Request("handler", "req-h", callback));
        await CompleteTurnAsync(handler, Finish());
        _transport.Down = true;
        Assert.True(await _handler.HandleAsync((await RelayAsync(handler)).Single(), Ct));
        var waiting = (await CallbacksAsync(handler)).Single();
        Assert.Equal((CompletionCallbackState.BackingOff, 1), (waiting.State, waiting.Attempt));
        Assert.Contains("hedef kapalı", waiting.LastAttemptFailure.Message, StringComparison.Ordinal);

        // Silme geri çağrıyı bekler.
        Assert.Equal(FlowDeleteStatus.Busy, (await _engine.DeleteRunAsync(handler, requested: true, Ct)).Status);
        await _engine.UpdateAsync(handler, (m, now) => m.RequestDeletion(now), Ct);
        int retentions = (await AlarmsAsync(handler)).Count(a => a.Retention is not null);

        NewEngine();
        _time.Advance(TimeSpan.FromSeconds(1));
        var retry = Assert.Single(await AlarmsAsync(handler), a => a.RelayRetry is not null);
        Assert.True(await new FlowAlarmHandler(_engine).HandleAsync(retry, Ct));
        Assert.True(await new FlowAlarmHandler(_engine).HandleAsync(retry, Ct)); // tekrarı ikinci bir teslim doğurmaz
        var records = await RelayAsync(handler);
        Assert.Equal(2, records.Count);
        Assert.True(await _handler.HandleAsync(records[1], Ct));

        var done = (await CallbacksAsync(handler)).Single();
        Assert.Equal((CompletionCallbackState.Succeeded, 2), (done.State, done.Attempt));
        Assert.Single(await HistoryAsync(caller), e => e.EventType == EventType.NexusOperationCompleted);
        Assert.Equal(retentions + 1, (await AlarmsAsync(handler)).Count(a => a.Retention is not null)); // silme beklemeden sürer
        Assert.Equal(FlowDeleteStatus.Deleted, (await _engine.DeleteRunAsync(handler, requested: true, Ct)).Status);
    }

    [Fact]
    public async Task Callback_follows_the_chain_and_fires_when_it_ends()
    {
        var (caller, callback) = await CallerAsync();
        var first = await StartAsync(Request("handler", "req-h", callback));
        _time.Advance(TimeSpan.FromSeconds(5)); // hemen devam eden zincirin ilk turn'ü geciktirilirdi
        await CompleteTurnAsync(first, ContinueAsNew());
        Assert.Empty(await RelayAsync(first));
        Assert.Equal(CompletionCallbackState.Standby, (await CallbacksAsync(first)).Single().State);

        var second = first with { RunId = (await _engine.GetCurrentAsync(Realm, "handler", Ct))!.RunId };
        Assert.Equal(callback, (await CallbacksAsync(second)).Single().Callback);
        await CompleteTurnAsync(second, Finish("zincir"));
        Assert.True(await _handler.HandleAsync((await RelayAsync(second)).Single(), Ct));
        Assert.Equal("zincir", (await HistoryAsync(caller)).Single(e => e.EventType == EventType.NexusOperationCompleted)
            .NexusOperationCompletedEventAttributes.Result.Data.ToStringUtf8());
    }

    [Fact]
    public async Task Callers_attached_to_a_running_workflow_all_get_its_result()
    {
        var (caller1, callback1) = await CallerAsync("caller-1");
        var (caller2, callback2) = await CallerAsync("caller-2");
        var handler = await StartAsync(Request("handler", "req-1", callback1));
        var attach = Request("handler", "req-2", callback2) with
        {
            ConflictPolicy = WorkflowIdConflictPolicy.UseExisting, OnConflict = new FlowAttachOptions(RequestId: true, Links: true, Callbacks: true),
        };
        for (int i = 0; i < 2; i++) // aynı istek iki kez: tek ekleme
        {
            var attached = await _engine.StartAsync(attach, Ct);
            Assert.Equal((FlowCallStatus.Ok, handler.RunId, false, true), (attached.Status, attached.RunId, attached.Started, attached.Attached));
        }
        var updated = (await HistoryAsync(handler)).Single(e => e.EventType == EventType.WorkflowExecutionOptionsUpdated);
        Assert.Equal(callback2, updated.WorkflowExecutionOptionsUpdatedEventAttributes.AttachedCompletionCallbacks.Single());

        await CompleteTurnAsync(handler, Finish());
        foreach (var record in await RelayAsync(handler))
        {
            Assert.True(await _handler.HandleAsync(record, Ct));
        }
        foreach (var caller in new[] { caller1, caller2 })
        {
            Assert.Single(await HistoryAsync(caller), e => e.EventType == EventType.NexusOperationCompleted);
        }
        var link = (await HistoryAsync(caller2)).Single(e => e.EventType == EventType.NexusOperationStarted).Links.Single().WorkflowEvent;
        Assert.Equal("req-2", link.RequestIdRef.RequestId); // ekleme olayını gösterir
    }

    [Fact]
    public async Task Too_many_callbacks_are_refused_without_attaching()
    {
        var (_, callback) = await CallerAsync();
        var handler = await StartAsync(Request("handler", "req-1", [.. Enumerable.Repeat(callback, 32)]));
        var attach = Request("handler", "req-2", callback) with
        {
            ConflictPolicy = WorkflowIdConflictPolicy.UseExisting, OnConflict = new FlowAttachOptions(RequestId: true, Links: true, Callbacks: true),
        };
        Assert.Equal(FlowCallStatus.Invalid, (await _engine.StartAsync(attach, Ct)).Status);
        Assert.Equal(32, (await CallbacksAsync(handler)).Length);
    }

    [Fact]
    public async Task Reset_of_the_handler_moves_the_callbacks_to_the_new_run()
    {
        var (caller1, callback1) = await CallerAsync("caller-1");
        var (caller2, callback2) = await CallerAsync("caller-2");
        var old = await StartAsync(Request("handler", "req-1", callback1));
        await CompleteTurnAsync(old); // 4: reset noktası
        // Reset noktasından sonra eklenen: yeni run'a yeniden uygulanır.
        await _engine.StartAsync(Request("handler", "req-2", callback2) with
        {
            ConflictPolicy = WorkflowIdConflictPolicy.UseExisting, OnConflict = new FlowAttachOptions(RequestId: true, Links: true, Callbacks: true),
        }, Ct);
        var reset = await _engine.ResetAsync(new FlowResetRequest(Realm, "handler", null, 4, "yeniden", "reset-1"), Ct);
        Assert.Equal(FlowCallStatus.Ok, reset.Status);
        var current = old with { RunId = reset.RunId };
        Assert.Empty(await RelayAsync(old)); // reset'in sonlandırdığı run bildirmez
        Assert.Equal([callback1, callback2], (await CallbacksAsync(current)).Select(c => c.Callback));

        // Başlatmayı yineleyen istek yeni run'ı bulur.
        var repeated = await _engine.StartAsync(Request("handler", "req-1", callback1), Ct);
        Assert.Equal((FlowCallStatus.Ok, reset.RunId, false), (repeated.Status, repeated.RunId, repeated.Attached));

        await CompleteTurnAsync(current, Finish());
        foreach (var record in await RelayAsync(current))
        {
            Assert.True(await _handler.HandleAsync(record, Ct));
        }
        foreach (var caller in new[] { caller1, caller2 })
        {
            Assert.Single(await HistoryAsync(caller), e => e.EventType == EventType.NexusOperationCompleted);
        }
    }

    [Fact]
    public async Task Result_reaches_the_run_that_replaced_a_reset_caller()
    {
        var (caller, callback) = await CallerAsync();
        var handler = await StartAsync(Request("handler", "req-h", callback));
        await _engine.UpdateAsync(caller, (m, now) => m.Signal("go", null, null, "client", "s-1", now), Ct);
        await CompleteTurnAsync(caller);
        long finish = (await HistoryAsync(caller)).Last(e => e.EventType == EventType.WorkflowTaskCompleted).EventId;
        var reset = await _engine.ResetAsync(new FlowResetRequest(Realm, "caller", null, finish, "yeniden", "reset-1"), Ct);
        Assert.Equal(FlowCallStatus.Ok, reset.Status);

        await CompleteTurnAsync(handler, Finish());
        Assert.True(await _handler.HandleAsync((await RelayAsync(handler)).Single(), Ct));
        Assert.Equal(CompletionCallbackState.Succeeded, (await CallbacksAsync(handler)).Single().State);
        Assert.Single(await HistoryAsync(caller with { RunId = reset.RunId }), e => e.EventType == EventType.NexusOperationCompleted);
        Assert.DoesNotContain(await HistoryAsync(caller), e => e.EventType == EventType.NexusOperationCompleted);
    }

    [Fact]
    public async Task Callbacks_nobody_waits_for_fail_without_a_retry()
    {
        var (caller, callback) = await CallerAsync();
        await _engine.UpdateAsync(caller, (m, now) => m.Terminate("bitti", null, "client", now), Ct);
        var broken = new Callback { Nexus = new() { Url = NexusCallbacks.SystemUrl, Header = { [NexusCallbacks.TokenHeader] = "çöp" } } };
        var handler = await StartAsync(Request("handler", "req-h", callback, broken));
        await CompleteTurnAsync(handler, Finish());
        foreach (var record in await RelayAsync(handler))
        {
            Assert.True(await _handler.HandleAsync(record, Ct));
        }
        var callbacks = await CallbacksAsync(handler);
        Assert.All(callbacks, c => Assert.Equal(CompletionCallbackState.Failed, c.State));
        Assert.Equal(["operation not found", "invalid callback token"], callbacks.Select(c => c.LastAttemptFailure.Message));
        Assert.DoesNotContain(await AlarmsAsync(handler), a => a.RelayRetry is not null);
    }

    [Fact]
    public async Task Failure_termination_and_timeout_reach_the_caller_as_operation_failures()
    {
        async Task<HistoryEvent> OutcomeAsync(string id, Func<FlowRef, Task> close)
        {
            var (caller, callback) = await CallerAsync("caller-" + id);
            var handler = await StartAsync(Request("handler-" + id, "req", callback));
            await close(handler);
            Assert.True(await _handler.HandleAsync((await RelayAsync(handler)).Single(), Ct));
            return (await HistoryAsync(caller)).Single(e => e.EventType is EventType.NexusOperationFailed or EventType.NexusOperationCanceled);
        }

        var failed = await OutcomeAsync("failed", f => CompleteTurnAsync(f, new Command
        {
            CommandType = CommandType.FailWorkflowExecution,
            FailWorkflowExecutionCommandAttributes = new() { Failure = new Failure { Message = "para yok", ApplicationFailureInfo = new() { Type = "Payment" } } },
        }));
        var failure = failed.NexusOperationFailedEventAttributes.Failure;
        Assert.Equal(("op-1", "para yok", "Payment"),
            (failure.NexusOperationExecutionFailureInfo.OperationToken, failure.Cause.Message, failure.Cause.ApplicationFailureInfo.Type));

        var canceled = await OutcomeAsync("canceled", async f =>
        {
            await _engine.UpdateAsync(f, (m, now) => m.RequestCancel("yeter", "client", now), Ct);
            await CompleteTurnAsync(f, new Command { CommandType = CommandType.CancelWorkflowExecution, CancelWorkflowExecutionCommandAttributes = new() });
        });
        Assert.NotNull(canceled.NexusOperationCanceledEventAttributes.Failure.Cause.CanceledFailureInfo);

        var terminated = await OutcomeAsync("terminated",
            async f => await _engine.UpdateAsync(f, (m, now) => m.Terminate("gizli neden", null, "client", now), Ct));
        var cause = terminated.NexusOperationFailedEventAttributes.Failure.Cause;
        Assert.Equal("operation terminated", cause.Message); // neden çağırana söylenmez
        Assert.NotNull(cause.TerminatedFailureInfo);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Reset_caller_takes_over_the_results_recorded_after_the_reset_point(bool exclude)
    {
        var (caller, callback) = await CallerAsync();
        await _engine.UpdateAsync(caller, (m, now) => m.Signal("go", null, null, "client", "s-1", now), Ct);
        await CompleteTurnAsync(caller);
        long finish = (await HistoryAsync(caller)).Last(e => e.EventType == EventType.WorkflowTaskCompleted).EventId;
        var handler = await StartAsync(Request("handler", "req-h", callback));
        await CompleteTurnAsync(handler, Finish());
        Assert.True(await _handler.HandleAsync((await RelayAsync(handler)).Single(), Ct));
        var original = (await HistoryAsync(caller)).Single(e => e.EventType == EventType.NexusOperationCompleted);

        var reset = await _engine.ResetAsync(new FlowResetRequest(Realm, "caller", null, finish, "yeniden", "reset-1", ReapplyNexus: !exclude), Ct);
        Assert.Equal(FlowCallStatus.Ok, reset.Status);
        var run = caller with { RunId = reset.RunId };
        var copies = (await HistoryAsync(run)).Where(e => e.EventType == EventType.NexusOperationCompleted).ToList();
        Assert.Equal(exclude ? 0 : 1, copies.Count);
        Assert.Equal(exclude ? 1 : 0, await _engine.ReadAsync(run, m => m.NexusOperations.Count, Ct)); // hariç tutulunca yeniden çağrılır
        if (!exclude)
        {
            Assert.Equal(original.NexusOperationCompletedEventAttributes, copies[0].NexusOperationCompletedEventAttributes);
            NewEngine();
            Assert.Empty(await _engine.ReadAsync(run, m => m.NexusOperations.Keys.ToList(), Ct) ?? []);
        }
    }
}
