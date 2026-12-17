using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
using Microsoft.Extensions.Time.Testing;
using Seyir.Core;
using Seyir.Core.Cells;
using Seyir.Core.Flows;
using Seyir.Core.Lanes;
using Seyir.Core.Nexus;
using Seyir.Core.Ports;
using Seyir.Core.Queues;
using Seyir.Persistence;
using Seyir.Persistence.Sqlite;
using Seyir.Protocol.Node;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Command.V1;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.History.V1;
using Temporalio.Api.Nexus.V1;

namespace Seyir.Engine.Tests;

/// <summary>Nexus çağrısının yürütülmesi: işlem flow'dan okunur, sahte hedefe verilir, sonuç flow'a yazılır (gerçek SQLite).</summary>
public sealed class NexusOutboundHandlerTests : IAsyncLifetime, INexusTransport
{
    private static readonly CellId Cell = new(1);
    private static readonly RealmId Realm = RealmNames.IdOf("orders-ns");
    private static readonly RealmId Target = RealmNames.IdOf("payments-ns");
    private static readonly Guid EndpointId = Guid.Parse("0197a000-0000-7000-8000-000000000001");

    private readonly FakeTimeProvider _time = new(new DateTimeOffset(2026, 12, 16, 9, 0, 0, TimeSpan.Zero));
    private SqliteDatabase _db = null!;
    private SqliteCellQueueStore _queue = null!;
    private CellContext _cell = null!;
    private FlowEngine _engine = null!;
    private NexusOutboundHandler _handler = null!;

    private NexusEndpoint? _endpoint = new(EndpointId, "payments", 1, new NexusEndpointData
    {
        Worker = new NexusEndpointData.Types.Worker { NamespaceId = Target.ToString(), TaskQueue = "pay-q" },
    });
    private Func<NexusOfferResult> _answer = () => throw new InvalidOperationException("çağrı beklenmiyordu");
    private readonly List<(RealmId Realm, string TaskQueue, NexusTask Task, TimeSpan Timeout)> _offers = [];

    ValueTask<NexusEndpoint?> INexusTransport.FindEndpointAsync(string id, string name, CancellationToken ct) => ValueTask.FromResult(_endpoint);

    ValueTask<NexusOfferResult> INexusTransport.OfferAsync(RealmId realm, string taskQueue, NexusTask task, TimeSpan timeout, CancellationToken ct)
    {
        _offers.Add((realm, taskQueue, task, timeout));
        return ValueTask.FromResult(_answer());
    }

    public async ValueTask InitializeAsync()
    {
        _db = new SqliteDatabase($"Data Source=nexus-{Guid.NewGuid():N};Mode=Memory;Cache=Shared");
        await using (var conn = await _db.OpenAsync(Ct))
        await using (var session = new SqliteSchemaSession(conn))
        {
            var runner = new MigrationRunner(SqliteSchema.Steps, TimeProvider.System);
            await runner.MigrateAsync(session, runner.LatestVersion, contractGateOpen: true, Ct);
        }
        _queue = new SqliteCellQueueStore(_db);
        _cell = (await CellContext.AcquireAsync(Cell, new SqliteCellLeaseStore(_db), () => FlowCodec.Encode(new CellState()), null, Ct))!;
        Reload();
    }

    /// <summary>Boş önbellekle yeni motor: kayıtlar depodan okunur.</summary>
    private void Reload(IFlowStore? flows = null, int? maxBatchBytes = null)
    {
        var options = new FlowEngineOptions { Time = _time };
        _engine = new FlowEngine(_cell, flows ?? new SqliteFlowStore(_db), new SqliteJournalStore(_db),
            maxBatchBytes is { } max ? options with { MaxEventBatchBytes = max } : options);
        _handler = new NexusOutboundHandler(_engine, this, new OutboundBreakers(_time), 1_000, _time);
    }

    public async ValueTask DisposeAsync()
    {
        await _cell.DisposeAsync();
        await _db.DisposeAsync();
    }

    private async Task<(FlowRef Flow, OutboundRecord Call)> ScheduleAsync(Action<ScheduleNexusOperationCommandAttributes>? edit = null)
    {
        var started = await _engine.StartAsync(new FlowStartRequest(Realm, "caller", "req", "CallerFlow", "orders", null, null,
            TimeSpan.FromSeconds(10), "client") { RealmName = "orders-ns" }, Ct);
        var flow = new FlowRef(Realm, "caller", started.RunId);
        var attributes = new ScheduleNexusOperationCommandAttributes
        {
            Endpoint = "payments", Service = "Payments", Operation = "charge", Input = new Payload { Data = ByteString.CopyFromUtf8("42") },
            NexusHeader = { ["trace-id"] = "abc" },
        };
        edit?.Invoke(attributes);
        long scheduled = await _engine.ReadAsync(flow, m => m.Info.Turn.ScheduledEventId, Ct);
        await _engine.UpdateAsync(flow, (m, now) => m.RecordTurnStarted(scheduled, "poll", "worker", now), Ct);
        long startedId = await _engine.ReadAsync(flow, m => m.Info.Turn.StartedEventId, Ct);
        var command = new Command { CommandType = CommandType.ScheduleNexusOperation, ScheduleNexusOperationCommandAttributes = attributes };
        Assert.Equal(FlowCallStatus.Ok, (await _engine.UpdateAsync(flow, (m, now) => m.CompleteTurn(startedId, new TurnCompletion([command], "worker")
        {
            NexusEndpoints = new Dictionary<string, Guid> { ["payments"] = EndpointId },
        }, now), Ct)).Status);
        return (flow, (await CallsAsync()).Single());
    }

    private async Task<List<OutboundRecord>> CallsAsync() =>
        [.. (await _queue.ReadAsync(Cell, CellQueueKind.Outbound, QueueKey.Min, QueueKey.Max, 100, Ct)).Tasks.Select(t => FlowCodec.Decode(t.Payload, OutboundRecord.Parser))];

    private async Task<HistoryEvent?> OutcomeAsync(FlowRef flow) => (await _engine.ReadHistoryAsync(flow, 1, Ct))!
        .SingleOrDefault(e => e.EventType is EventType.NexusOperationCompleted or EventType.NexusOperationFailed or EventType.NexusOperationTimedOut);

    private static NexusOfferResult Success() => new(new Response { StartOperation = new() { SyncSuccess = new() { Payload = new() { Data = ByteString.CopyFromUtf8("ok") } } } }, null, null);

    [Fact]
    public async Task Call_carries_the_operation_and_records_the_result_after_a_reload()
    {
        var (flow, call) = await ScheduleAsync(a => a.ScheduleToCloseTimeout = Duration.FromTimeSpan(TimeSpan.FromMinutes(5)));
        Reload();
        _time.Advance(TimeSpan.FromSeconds(60));
        _answer = Success;
        Assert.Equal(OutboundResult.Answered, await _handler.CallAsync(call, Ct));

        var offer = _offers.Single();
        Assert.Equal((Target, "pay-q", NexusOutboundHandler.RequestTimeout), (offer.Realm, offer.TaskQueue, offer.Timeout));
        Assert.Equal(TimeSpan.FromMinutes(4), offer.Task.OperationTimeout.ToTimeSpan());
        var request = offer.Task.Request;
        Assert.Equal("abc", request.Header["trace-id"]);
        Assert.Equal(("Payments", "charge", "42"), (request.StartOperation.Service, request.StartOperation.Operation, request.StartOperation.Payload.Data.ToStringUtf8()));
        Assert.True(request.Capabilities.TemporalFailureResponses);
        Assert.Equal(NexusCallbacks.SystemUrl, request.StartOperation.Callback);
        var target = NexusCallbacks.TargetOf(new Callback { Nexus = new() { Url = request.StartOperation.Callback, Header = { request.StartOperation.CallbackHeader } } })!;
        Assert.Equal((Realm.ToString(), "caller", flow.RunId.ToString(), call.Start.ScheduledEventId, request.StartOperation.RequestId),
            (target.RealmId, target.FlowId, target.RunId, target.ScheduledEventId, target.RequestId));
        Assert.Contains($"/workflows/caller/{flow.RunId}/history", request.StartOperation.Links.Single().Url, StringComparison.Ordinal);
        Assert.Equal("ok", (await OutcomeAsync(flow))!.NexusOperationCompletedEventAttributes.Result.Data.ToStringUtf8());

        // Kuyruk aynı kaydı yeniden işlerse (cell devri) hedefe gidilmez.
        Assert.Equal(OutboundResult.NotCalled, await _handler.CallAsync(call, Ct));
        Assert.Single(_offers);
    }

    [Fact]
    public async Task Silent_target_is_a_failure_of_the_target_and_the_call_is_retried()
    {
        var (flow, call) = await ScheduleAsync();
        _answer = () => new NexusOfferResult(null, null, null, TimedOut: true);
        Assert.Equal(OutboundResult.TargetFailed, await _handler.CallAsync(call, Ct));
        Assert.Null(await OutcomeAsync(flow));
        Reload(); // geri çekilen deneme kalıcıdır
        Assert.Equal(NexusOperationState.BackingOff, await _engine.ReadAsync(flow, m => m.NexusOperations.Values.Single().State, Ct));
    }

    [Fact]
    public async Task Exhausted_time_ends_the_operation_without_a_call()
    {
        var (flow, call) = await ScheduleAsync(a => a.ScheduleToStartTimeout = Duration.FromTimeSpan(TimeSpan.FromSeconds(10)));
        _time.Advance(TimeSpan.FromSeconds(9));
        Assert.Equal(OutboundResult.NotCalled, await _handler.CallAsync(call, Ct));
        Assert.Equal(TimeoutType.ScheduleToStart, (await OutcomeAsync(flow))!.NexusOperationTimedOutEventAttributes.Failure.Cause.TimeoutFailureInfo.TimeoutType);
    }

    [Fact]
    public async Task Missing_endpoint_fails_the_operation()
    {
        var (flow, call) = await ScheduleAsync();
        _endpoint = null;
        Assert.Equal(OutboundResult.NotCalled, await _handler.CallAsync(call, Ct));
        var cause = (await OutcomeAsync(flow))!.NexusOperationFailedEventAttributes.Failure.Cause;
        Assert.Equal(("endpoint not registered", "NOT_FOUND"), (cause.Message, cause.NexusHandlerFailureInfo.Type));
    }

    [Fact]
    public async Task Deferred_call_moves_to_an_alarm_and_an_unreachable_lane_is_not_recorded()
    {
        var (flow, call) = await ScheduleAsync();
        _answer = () => throw new LaneUnavailableException("lane yok");
        await Assert.ThrowsAsync<LaneUnavailableException>(async () => await _handler.CallAsync(call, Ct));
        Assert.Equal((1, NexusOperationState.Scheduled), await _engine.ReadAsync(flow, m => (m.NexusOperations.Values.Single().Attempt, m.NexusOperations.Values.Single().State), Ct));

        Assert.True(await _handler.DeferAsync(call, default, Ct));
        Assert.Equal(1, await _engine.ReadAsync(flow, m => m.NexusOperations.Values.Single().DeferAttempt, Ct));
        Assert.Equal(OutboundResult.NotCalled, await _handler.CallAsync(call, Ct)); // eski kayıt bayat
    }

    /// <summary>İşlemi başlatır ve iptalini ister; iptal çağrısının kaydını döner.</summary>
    private async Task<(FlowRef Flow, OutboundRecord Call)> CancelAsync(Action<ScheduleNexusOperationCommandAttributes>? edit = null)
    {
        var (flow, start) = await ScheduleAsync(edit);
        _answer = () => new(new Response { StartOperation = new() { AsyncSuccess = new() { OperationToken = "tok" } } }, null, null);
        Assert.Equal(OutboundResult.Answered, await _handler.CallAsync(start, Ct));
        _offers.Clear();
        long scheduled = await _engine.ReadAsync(flow, m => m.Info.Turn.ScheduledEventId, Ct);
        await _engine.UpdateAsync(flow, (m, now) => m.RecordTurnStarted(scheduled, "poll-2", "worker", now), Ct);
        long startedId = await _engine.ReadAsync(flow, m => m.Info.Turn.StartedEventId, Ct);
        var command = new Command
        {
            CommandType = CommandType.RequestCancelNexusOperation,
            RequestCancelNexusOperationCommandAttributes = new() { ScheduledEventId = start.Start.ScheduledEventId },
        };
        Assert.Equal(FlowCallStatus.Ok, (await _engine.UpdateAsync(flow, (m, now) => m.CompleteTurn(startedId, new TurnCompletion([command], "worker"), now), Ct)).Status);
        return (flow, (await CallsAsync()).Single(c => c.Cancel is not null));
    }

    [Fact]
    public async Task Cancel_request_carries_the_token_and_the_headers_and_its_outcome_is_recorded()
    {
        var (flow, call) = await CancelAsync();
        Reload();
        _answer = () => new NexusOfferResult(null, null, null, TimedOut: true);
        Assert.Equal(OutboundResult.TargetFailed, await _handler.CallAsync(call, Ct));
        Assert.Equal(NexusCancellationState.BackingOff, await _engine.ReadAsync(flow, m => m.NexusOperations.Values.Single().Cancellation.State, Ct));
        var request = _offers.Single().Task.Request;
        Assert.Equal(("Payments", "charge", "tok", "abc"),
            (request.CancelOperation.Service, request.CancelOperation.Operation, request.CancelOperation.OperationToken, request.Header["trace-id"]));
        Assert.Equal(OutboundResult.NotCalled, await _handler.CallAsync(call, Ct)); // geri çekilen deneme
    }

    [Fact]
    public async Task Delivered_cancel_request_is_reported_to_the_workflow()
    {
        var (flow, call) = await CancelAsync();
        _answer = () => new(new Response { CancelOperation = new() }, null, null);
        Assert.Equal(OutboundResult.Answered, await _handler.CallAsync(call, Ct));
        Assert.Contains((await _engine.ReadHistoryAsync(flow, 1, Ct))!, e => e.EventType == EventType.NexusOperationCancelRequestCompleted);
    }

    [Fact]
    public async Task Cancel_request_is_not_sent_when_the_operation_is_about_to_time_out()
    {
        var (flow, call) = await CancelAsync(a => a.StartToCloseTimeout = Duration.FromTimeSpan(TimeSpan.FromSeconds(10)));
        _time.Advance(TimeSpan.FromSeconds(9));
        Assert.Equal(OutboundResult.NotCalled, await _handler.CallAsync(call, Ct));
        Assert.Empty(_offers);
        var failed = (await _engine.ReadHistoryAsync(flow, 1, Ct))!.Single(e => e.EventType == EventType.NexusOperationCancelRequestFailed);
        Assert.Equal(TimeoutType.StartToClose, failed.NexusOperationCancelRequestFailedEventAttributes.Failure.TimeoutFailureInfo.TimeoutType);
    }

    /// <summary>Verilen sayıda flow yazısını hatayla düşüren depo.</summary>
    public class FlakyFlows : System.Reflection.DispatchProxy
    {
        public IFlowStore Inner { get; set; } = null!;
        public int Failures { get; set; }

        protected override object? Invoke(System.Reflection.MethodInfo? targetMethod, object?[]? args) =>
            targetMethod!.Name.StartsWith("Update", StringComparison.Ordinal) && Failures-- > 0
                ? throw new TimeoutException("depo")
                : targetMethod.Invoke(Inner, args);
    }

    [Fact]
    public async Task Answer_that_could_not_be_written_is_written_again_without_a_second_call()
    {
        var (flow, call) = await ScheduleAsync();
        var flows = System.Reflection.DispatchProxy.Create<IFlowStore, FlakyFlows>();
        // ReSharper disable once SuspiciousTypeConversion.Global // DispatchProxy örneği bu tipten türer
        var flaky = (FlakyFlows)flows;
        (flaky.Inner, flaky.Failures) = (new SqliteFlowStore(_db), 3);
        Reload(flows);
        _answer = Success;
        var running = _handler.CallAsync(call, Ct).AsTask();
        while (!running.IsCompleted)
        {
            _time.Advance(TimeSpan.FromMilliseconds(50));
            await Task.Delay(5, Ct);
        }
        Assert.Equal(OutboundResult.Answered, await running);
        Assert.True(flaky.Failures <= 0);
        Assert.Single(_offers);
        Assert.NotNull((await OutcomeAsync(flow))!.NexusOperationCompletedEventAttributes);
    }

    [Fact]
    public async Task Result_that_does_not_fit_into_the_workflow_fails_the_operation()
    {
        var (flow, call) = await ScheduleAsync();
        Reload(maxBatchBytes: 600);
        _answer = () => new(new Response { StartOperation = new() { SyncSuccess = new() { Payload = new() { Data = ByteString.CopyFrom(new byte[900]) } } } }, null, null);
        Assert.Equal(OutboundResult.Answered, await _handler.CallAsync(call, Ct));
        Assert.Single(_offers);
        Assert.Contains("does not fit", (await OutcomeAsync(flow))!.NexusOperationFailedEventAttributes.Failure.Cause.Message, StringComparison.Ordinal);
    }
}
