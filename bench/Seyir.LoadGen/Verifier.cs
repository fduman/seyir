using System.Collections.Concurrent;
using System.Globalization;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.History.V1;
using Temporalio.Client;
using Temporalio.Common;
using Temporalio.Exceptions;
using Temporalio.Worker;

namespace Seyir.LoadGen;

/// <summary>
/// Çökme testinden sonra geçmiş doğrulaması (--Mode=verify): koşunun her workflow'u (ve child'ları, continue-as-new
/// zinciri) için geçmiş okunur ve
/// - olay kimlikleri 1'den kesintisiz;
/// - zincirin son run'ı tamamlanmış, öncekiler continue-as-new ile kapanmış;
/// - her activity için en çok bir başlama ve tam bir sonuç; her timer için tam bir TimerFired ya da iptal;
///   her workflow task'ı için en çok bir başlama ve bir sonuç; her child için en çok bir başlama ve tam bir sonuç;
/// - signal senaryosunda zincir boyunca signal sayısı tam --Signals (tekrar ya da kayıp yok);
/// - geçmiş SDK replayer'dan determinizm hatası olmadan geçer.
/// Bulunamayan workflow'lar (başlatma isteği başarısız olmuş) ayrıca sayılır; --RetryFor verilmişse her biri sorundur.
/// </summary>
public static class Verifier
{
    public static async Task<int> RunAsync(ITemporalClient client, LoadOptions o)
    {
        var problems = new ConcurrentBag<string>();
        var histories = new ConcurrentBag<WorkflowHistory>();
        int verified = 0, missing = 0;
        await Parallel.ForEachAsync(Enumerable.Range(0, o.VerifyCount), new ParallelOptions { MaxDegreeOfParallelism = 32 }, async (i, ct) =>
        {
            string id = $"{o.RunId}-0-{o.Scenario}-{i}";
            var chain = await ChainAsync(client, id, problems);
            if (chain is null)
            {
                Interlocked.Increment(ref missing);
                return;
            }
            Check(id, chain, o.Scenario, o.Signals, problems, histories);
            if (o.Scenario == "child")
            {
                foreach (var started in chain.SelectMany(h => h.Events).Where(e => e.ChildWorkflowExecutionStartedEventAttributes is not null))
                {
                    var childId = started.ChildWorkflowExecutionStartedEventAttributes.WorkflowExecution.WorkflowId;
                    var child = await ChainAsync(client, childId, problems);
                    if (child is null)
                    {
                        problems.Add($"{childId}: child'ın geçmişi yok");
                        continue;
                    }
                    Check(childId, child, "activity", 0, problems, histories);
                }
            }
            Interlocked.Increment(ref verified);
        });

        if (o.RetryFor > TimeSpan.Zero && missing > 0)
        {
            // Yük yeniden denemeyle koştuysa her başlatma ya oldu ya da hâlâ sürüyordu: bulunamayan workflow kayıptır.
            problems.Add($"{missing} workflow bulunamadı (yük --RetryFor ile koştu)");
        }

        // Replay: toplu, aynı worker seçenekleriyle (bütün yük workflow'ları kayıtlı).
        var replayer = new WorkflowReplayer(new WorkflowReplayerOptions()
            .AddWorkflow<ActivityWorkflow>().AddWorkflow<TimerWorkflow>().AddWorkflow<SignalWorkflow>()
            .AddWorkflow<ChildFanOutWorkflow>().AddWorkflow<HistoryWorkflow>().AddWorkflow<HeartbeatWorkflow>()
            .AddWorkflow<UpdateWorkflow>());
        int replayed = 0;
        await foreach (var result in replayer.ReplayWorkflowsAsync(ToAsync(histories)))
        {
            replayed++;
            if (result.ReplayFailure is { } failure)
            {
                problems.Add($"{result.History.Id}: replay hatası: {failure.Message}");
            }
        }

        foreach (var p in problems.OrderBy(p => p, StringComparer.Ordinal).Take(50))
        {
            Console.WriteLine($"SORUN {p}");
        }
        Console.WriteLine(string.Create(CultureInfo.InvariantCulture,
            $"verify {o.Scenario} {o.RunId}: doğrulanan {verified}, bulunamayan {missing}, replay edilen geçmiş {replayed}, sorun {problems.Count}"));
        return problems.IsEmpty ? 0 : 1;
    }

    private static async IAsyncEnumerable<WorkflowHistory> ToAsync(IEnumerable<WorkflowHistory> histories)
    {
        foreach (var h in histories)
        {
            yield return h;
        }
        await Task.CompletedTask;
    }

    /// <summary>
    /// Zincirin run'ları, ilkinden sonuncusuna; workflow yoksa null. Zincirin ortasında bir run bulunamazsa sorundur
    /// (koşu saklama süresinden kısa: silinmiş olamaz).
    /// </summary>
    private static async Task<List<WorkflowHistory>?> ChainAsync(ITemporalClient client, string id, ConcurrentBag<string> problems)
    {
        var chain = new List<WorkflowHistory>();
        string? runId = null;
        while (true)
        {
            WorkflowHistory history;
            try
            {
                history = await client.GetWorkflowHandle(id, runId).FetchHistoryAsync();
            }
            catch (RpcException e) when (e.Code == RpcException.StatusCode.NotFound)
            {
                if (chain.Count > 0)
                {
                    problems.Add($"{id}: zincirdeki önceki run {runId} bulunamadı");
                }
                return chain.Count == 0 ? null : chain;
            }
            chain.Insert(0, history);
            var previous = history.Events.FirstOrDefault()?.WorkflowExecutionStartedEventAttributes?.ContinuedExecutionRunId;
            if (string.IsNullOrEmpty(previous))
            {
                return chain;
            }
            runId = previous;
        }
    }

    private static void Check(string id, List<WorkflowHistory> chain, string scenario, int expectedSignals, ConcurrentBag<string> problems,
        ConcurrentBag<WorkflowHistory> histories)
    {
        int signals = 0;
        for (int r = 0; r < chain.Count; r++)
        {
            var events = chain[r].Events.ToList();
            string run = chain.Count > 1 ? $"{id} run {r + 1}/{chain.Count}" : id;
            histories.Add(chain[r]);
            for (int k = 0; k < events.Count; k++)
            {
                if (events[k].EventId != k + 1)
                {
                    problems.Add($"{run}: olay kimliği {k + 1} yerine {events[k].EventId}");
                    break;
                }
            }
            var last = events.Count > 0 ? events[^1].EventType : EventType.Unspecified;
            var expected = r == chain.Count - 1 ? EventType.WorkflowExecutionCompleted : EventType.WorkflowExecutionContinuedAsNew;
            if (last != expected)
            {
                problems.Add($"{run}: son olay {last}, beklenen {expected}");
            }
            signals += events.Count(e => e.EventType == EventType.WorkflowExecutionSignaled);

            CountPairs(run, "activity", events, problems,
                e => e.ActivityTaskScheduledEventAttributes is not null,
                e => e.ActivityTaskStartedEventAttributes?.ScheduledEventId,
                e => e.ActivityTaskCompletedEventAttributes?.ScheduledEventId ?? e.ActivityTaskFailedEventAttributes?.ScheduledEventId
                    ?? e.ActivityTaskTimedOutEventAttributes?.ScheduledEventId ?? e.ActivityTaskCanceledEventAttributes?.ScheduledEventId);
            CountPairs(run, "workflow task", events, problems,
                e => e.WorkflowTaskScheduledEventAttributes is not null,
                e => e.WorkflowTaskStartedEventAttributes?.ScheduledEventId,
                e => e.WorkflowTaskCompletedEventAttributes?.ScheduledEventId ?? e.WorkflowTaskFailedEventAttributes?.ScheduledEventId
                    ?? e.WorkflowTaskTimedOutEventAttributes?.ScheduledEventId,
                terminalRequired: false); // son workflow task'ı zincir kapanırken sonuçsuz kalabilir (ör. continue-as-new)
            CountPairs(run, "timer", events, problems,
                e => e.TimerStartedEventAttributes is not null,
                _ => null,
                e => e.TimerFiredEventAttributes?.StartedEventId ?? e.TimerCanceledEventAttributes?.StartedEventId);
            CountPairs(run, "child", events, problems,
                e => e.StartChildWorkflowExecutionInitiatedEventAttributes is not null,
                e => e.ChildWorkflowExecutionStartedEventAttributes?.InitiatedEventId,
                e => e.ChildWorkflowExecutionCompletedEventAttributes?.InitiatedEventId ?? e.ChildWorkflowExecutionFailedEventAttributes?.InitiatedEventId
                    ?? e.ChildWorkflowExecutionTimedOutEventAttributes?.InitiatedEventId ?? e.ChildWorkflowExecutionCanceledEventAttributes?.InitiatedEventId
                    ?? e.ChildWorkflowExecutionTerminatedEventAttributes?.InitiatedEventId ?? e.StartChildWorkflowExecutionFailedEventAttributes?.InitiatedEventId);
        }
        if (scenario == "signal" && signals != expectedSignals)
        {
            problems.Add($"{id}: signal sayısı {signals}, beklenen {expectedSignals}");
        }
    }

    /// <summary>Her başlatan olay için en çok bir başlama ve (terminalRequired ise) tam bir sonuç.</summary>
    private static void CountPairs(string run, string what, IReadOnlyList<HistoryEvent> events, ConcurrentBag<string> problems,
        Func<HistoryEvent, bool> isInitiated, Func<HistoryEvent, long?> startedOf, Func<HistoryEvent, long?> terminalOf,
        bool terminalRequired = true)
    {
        var initiated = events.Where(isInitiated).Select(e => e.EventId).ToHashSet();
        var started = events.Select(startedOf).Where(x => x is not null).GroupBy(x => x!.Value).ToDictionary(g => g.Key, g => g.Count());
        var terminal = events.Select(terminalOf).Where(x => x is not null).GroupBy(x => x!.Value).ToDictionary(g => g.Key, g => g.Count());
        foreach (long key in started.Keys.Concat(terminal.Keys).Where(k => !initiated.Contains(k)).Distinct())
        {
            problems.Add($"{run}: {what} {key} başlatılmadan sonuç ya da başlama olayı var");
        }
        foreach (long key in initiated)
        {
            int s = started.GetValueOrDefault(key), t = terminal.GetValueOrDefault(key);
            if (s > 1)
            {
                problems.Add($"{run}: {what} {key} {s} kez başladı");
            }
            if (t > 1 || (terminalRequired && t != 1))
            {
                problems.Add($"{run}: {what} {key} için {t} sonuç olayı");
            }
        }
    }
}
