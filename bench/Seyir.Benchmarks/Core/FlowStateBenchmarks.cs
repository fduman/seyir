using BenchmarkDotNet.Attributes;
using Seyir.Core.Flows;
using Seyir.Core.Ports;
using Temporalio.Api.Common.V1;

namespace Seyir.Benchmarks.Core;

/// <summary>Önbellekte olmayan bir flow'un kayıttan yeniden kurulması, bekleyen activity sayısına göre.</summary>
[MemoryDiagnoser]
[InProcess]
[BenchmarkCategory("Core")]
public class FlowStateBenchmarks
{
    private FlowRecord _record = null!;

    [Params(1, 100)]
    public int PendingSteps { get; set; }

    [GlobalSetup]
    public void Setup()
    {
        var m = FlowMachine.Start(BenchData.Request(), Guid.NewGuid(), Guid.NewGuid(), BenchData.T0);
        m.TakeChanges();
        FlowLifecycleBenchmarks.Ok(m.RecordTurnStarted(m.Info.Turn.ScheduledEventId, "poll-1", "worker", BenchData.T0));
        var commands = Enumerable.Range(0, PendingSteps).Select(i => BenchData.ScheduleActivity($"a{i}")).ToArray();
        FlowLifecycleBenchmarks.Ok(m.CompleteTurn(m.Info.Turn.StartedEventId, new TurnCompletion(commands, "worker"), BenchData.T0));
        m.TakeChanges();
        _record = new FlowRecord(FlowCodec.ToSnapshot(m, []), []);
    }

    [Benchmark]
    public int Load() => FlowCodec.Load(_record).Steps.Count;
}

/// <summary>
/// Tek activity'li bir workflow'un sunucuda ürettiği bütün yazılar, store'suz: başlatma, turn başlangıcı, activity
/// planlama, activity başlangıcı ve sonucu, ikinci turn, kapanış. Her yazıda journal düğümlere bölünür, task anahtarları
/// verilir, durum tam ya da delta olarak kodlanır.
/// </summary>
[MemoryDiagnoser]
[InProcess]
[BenchmarkCategory("Core")]
public class FlowLifecycleBenchmarks
{
    private readonly Payloads _result = BenchData.Payload(256);

    [Benchmark]
    public int Lifecycle()
    {
        var w = new BenchData.WriteEncoder();
        var m = FlowMachine.Start(BenchData.Request(), Guid.NewGuid(), Guid.NewGuid(), BenchData.T0);
        w.Write(m);
        Ok(m.RecordTurnStarted(m.Info.Turn.ScheduledEventId, "poll-1", "worker", BenchData.T0));
        w.Write(m);
        Ok(m.CompleteTurn(m.Info.Turn.StartedEventId, new TurnCompletion([BenchData.ScheduleActivity("a1")], "worker"), BenchData.T0));
        w.Write(m);
        long scheduled = m.Steps.Keys.First();
        Ok(m.RecordStepStarted(scheduled, "poll-2", "worker", BenchData.T0));
        w.Write(m);
        Ok(m.CompleteStep(scheduled, _result, "worker", BenchData.T0));
        w.Write(m);
        Ok(m.RecordTurnStarted(m.Info.Turn.ScheduledEventId, "poll-3", "worker", BenchData.T0));
        w.Write(m);
        Ok(m.CompleteTurn(m.Info.Turn.StartedEventId, new TurnCompletion([BenchData.CompleteWorkflow()], "worker"), BenchData.T0));
        w.Write(m);
        return w.Events;
    }

    internal static void Ok(FlowOpResult result)
    {
        if (result != FlowOpResult.Ok)
        {
            throw new InvalidOperationException($"unexpected {result}");
        }
    }
}
