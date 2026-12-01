using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
using Seyir.Core;
using Seyir.Core.Cells;
using Seyir.Core.Flows;
using Seyir.Core.Ports;
using Seyir.Core.Queues;
using Temporalio.Api.Command.V1;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.History.V1;

namespace Seyir.Benchmarks;

/// <summary>Benchmark'ların ortak verisi: sabit saat, realm, komutlar ve olay üreticileri.</summary>
internal static class BenchData
{
    public static readonly DateTimeOffset T0 = new(2026, 12, 1, 9, 0, 0, TimeSpan.Zero);
    public static readonly RealmId Realm = new(Guid.Parse("5b0f3c1e-2a4d-4c6e-8f10-1a2b3c4d5e6f"));

    /// <summary>Journal düğüm sınırı (FlowEngineOptions.MaxEventBatchBytes ile aynı).</summary>
    public const int MaxNodeBytes = 8 * 1024 * 1024;

    public static FlowStartRequest Request(string flowId = "order-1") =>
        new(Realm, flowId, $"req-{flowId}", "OrderFlow", "orders", Input: Payload(256), RunTimeout: null,
            TurnTimeout: TimeSpan.FromSeconds(10), Identity: "client");

    public static Payloads Payload(int bytes) => new()
    {
        Payloads_ = { new Payload { Metadata = { ["encoding"] = ByteString.CopyFromUtf8("binary/plain") }, Data = ByteString.CopyFrom(new byte[bytes]) } },
    };

    public static Command ScheduleActivity(string id) => new()
    {
        CommandType = CommandType.ScheduleActivityTask,
        ScheduleActivityTaskCommandAttributes = new ScheduleActivityTaskCommandAttributes
        {
            ActivityId = id,
            ActivityType = new ActivityType { Name = "Charge" },
            TaskQueue = new Temporalio.Api.TaskQueue.V1.TaskQueue { Name = "orders" },
            Input = Payload(256),
            StartToCloseTimeout = Duration.FromTimeSpan(TimeSpan.FromMinutes(1)),
        },
    };

    public static Command CompleteWorkflow() => new()
    {
        CommandType = CommandType.CompleteWorkflowExecution,
        CompleteWorkflowExecutionCommandAttributes = new CompleteWorkflowExecutionCommandAttributes { Result = Payload(256) },
    };

    /// <summary>Signal olayları: her biri <paramref name="payloadBytes"/> baytlık girdiyle.</summary>
    public static List<HistoryEvent> SignalEvents(int count, int payloadBytes)
    {
        var events = new List<HistoryEvent>(count);
        var time = Timestamp.FromDateTimeOffset(T0);
        for (int i = 0; i < count; i++)
        {
            events.Add(new HistoryEvent
            {
                EventId = i + 1,
                EventTime = time,
                EventType = EventType.WorkflowExecutionSignaled,
                WorkflowExecutionSignaledEventAttributes = new WorkflowExecutionSignaledEventAttributes
                {
                    SignalName = "approve",
                    Input = Payload(payloadBytes),
                    Identity = "client",
                },
            });
        }
        return events;
    }

    /// <summary>
    /// Tek activity'li workflow'un motordan geçen bütün yazıları (7 yazı): başlatma, turn başlangıcı, activity planlama,
    /// activity başlangıcı ve sonucu, ikinci turn, kapanış. Poll ve dispatch hariç.
    /// </summary>
    public static async Task<FlowRef> EngineLifecycleAsync(FlowEngine engine, string id, Payloads result)
    {
        var started = await engine.StartAsync(Request(id), default);
        Ok(started);
        var flow = new FlowRef(Realm, id, started.RunId);

        long scheduled = await engine.ReadAsync(flow, m => m.Info.Turn.ScheduledEventId, default);
        Ok(await engine.UpdateAsync(flow, (m, now) => m.RecordTurnStarted(scheduled, "poll-1", "worker", now), default));
        long turn = await engine.ReadAsync(flow, m => m.Info.Turn.StartedEventId, default);
        Ok(await engine.CompleteTurnAsync(flow, turn, new TurnCompletion([ScheduleActivity("a1")], "worker"), null, default));

        long step = await engine.ReadAsync(flow, m => m.Steps.Keys.First(), default);
        Ok(await engine.UpdateAsync(flow, (m, now) => m.RecordStepStarted(step, "poll-2", "worker", now), default));
        Ok(await engine.UpdateAsync(flow, (m, now) => m.CompleteStep(step, result, "worker", now), default));

        scheduled = await engine.ReadAsync(flow, m => m.Info.Turn.ScheduledEventId, default);
        Ok(await engine.UpdateAsync(flow, (m, now) => m.RecordTurnStarted(scheduled, "poll-3", "worker", now), default));
        turn = await engine.ReadAsync(flow, m => m.Info.Turn.StartedEventId, default);
        Ok(await engine.CompleteTurnAsync(flow, turn, new TurnCompletion([CompleteWorkflow()], "worker"), null, default));
        return flow;
    }

    public static void Ok(FlowCallResult result)
    {
        if (!result.IsOk)
        {
            throw new InvalidOperationException($"unexpected {result.Status}");
        }
    }

    /// <summary>
    /// Motorun bir yazıda yaptığı saf işi taklit eder: olayları journal düğümlerine böler, task anahtarlarını verir ve
    /// durum kaydını (ilk yazıda tam, sonra delta) kodlar. Kira ve store dışarıda kalır.
    /// </summary>
    public sealed class WriteEncoder
    {
        private long _nextId = 1;
        private long _stateVersion;

        public int Events { get; private set; }

        public void Write(FlowMachine machine)
        {
            var changes = machine.TakeChanges();
            var nodes = FlowCodec.SplitEvents(changes.Events, MaxNodeBytes) ?? throw new InvalidOperationException("event too large");
            int ids = nodes.Count + changes.Tasks.Count;
            var ticket = new WriteTicket(new Epoch(1), _nextId, _nextId + ids, default);
            var tasks = FlowCodec.AssignKeys(changes.Tasks, ticket, _nextId + nodes.Count);
            _nextId += ids;
            Events += changes.Events.Count;
            if (_stateVersion == 0)
            {
                _ = FlowCodec.ToSnapshot(machine, tasks);
            }
            else
            {
                _ = FlowCodec.ToMutation(machine, changes, _stateVersion, tasks);
            }
            _stateVersion++;
        }
    }
}
