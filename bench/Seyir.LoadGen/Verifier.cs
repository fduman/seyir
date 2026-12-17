using System.Collections.Concurrent;
using System.Globalization;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.History.V1;
using Temporalio.Client;
using Temporalio.Common;
using Temporalio.Converters;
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
/// <para>
/// Karışık namespace (<see cref="LoadOptions.Namespaces"/>): her namespace kendi istemcisiyle ve kendi payıyla (j'inci
/// namespace'e <c>i mod n = j</c> olan başlatmalar düşer) ayrı doğrulanır. Ek olarak her run'ın başlama girdisindeki ve
/// her activity girdisindeki namespace işareti (<see cref="NamespaceMarker"/>) okunan namespace'le aynı olmalı ve bir run
/// kimliği yalnızca bir namespace'te görünmelidir.
/// </para>
/// </summary>
public static class Verifier
{
    public static async Task<int> RunAsync(IReadOnlyList<ITemporalClient> clients, LoadOptions o)
    {
        var problems = new ConcurrentBag<string>();
        int replayed = 0;
        var runOwners = new ConcurrentDictionary<string, string>(StringComparer.Ordinal);
        int n = clients.Count;
        for (int j = 0; j < n; j++)
        {
            var client = clients[j];
            string ns = client.Options.Namespace;
            string? marker = o.MixedNamespaces ? ns : null;
            int count = o.VerifyCount > j ? (o.VerifyCount - j + n - 1) / n : 0;
            int verified = 0, missing = 0;
            int problemsBefore = problems.Count;
            var histories = new ConcurrentBag<WorkflowHistory>();
            // Eşzamansız Nexus işleminin handler workflow'u (--NexusCross: başka namespace'te).
            var handlerClient = clients.First(c => c.Options.Namespace == o.NexusTargetOf(ns));
            string handlerNs = handlerClient.Options.Namespace;
            var handlerHistories = new ConcurrentBag<WorkflowHistory>();
            await Parallel.ForEachAsync(Enumerable.Range(0, count), new ParallelOptions { MaxDegreeOfParallelism = 32 }, async (i, _) =>
            {
                string id = $"{o.RunId}-0-{o.Scenario}-{i}";
                var chain = await ChainAsync(client, id, problems);
                if (chain is null)
                {
                    Interlocked.Increment(ref missing);
                    return;
                }
                int fail = FailureInjection.FailAttemptsFor(id, o);
                Check(id, chain, o.Scenario, o.Signals, problems, histories, fail);
                CheckIsolation(client, ns, marker, id, chain, problems, runOwners);
                if (o.Scenario == "nexusasync")
                {
                    // Eşzamansız işlemin arkasındaki workflow (NexusWorkflow: kimlik + "-h").
                    string handlerId = id + "-h";
                    if (await ChainAsync(handlerClient, handlerId, problems) is { } handler)
                    {
                        Check(handlerId, handler, "activity", 0, problems, handlerHistories);
                        CheckIsolation(handlerClient, handlerNs, marker is null ? null : handlerNs, handlerId, handler, problems, runOwners);
                    }
                    else
                    {
                        problems.Add($"{handlerNs}/{handlerId}: handler workflow'unun geçmişi yok");
                    }
                }
                if (o.Scenario == "child")
                {
                    foreach (var started in chain.SelectMany(h => h.Events).Where(e => e.ChildWorkflowExecutionStartedEventAttributes is not null))
                    {
                        var childId = started.ChildWorkflowExecutionStartedEventAttributes.WorkflowExecution.WorkflowId;
                        var child = await ChainAsync(client, childId, problems);
                        if (child is null)
                        {
                            problems.Add($"{ns}/{childId}: child'ın geçmişi yok");
                            continue;
                        }
                        Check(childId, child, "activity", 0, problems, histories, fail);
                        CheckIsolation(client, ns, marker, childId, child, problems, runOwners);
                    }
                }
                Interlocked.Increment(ref verified);
            });

            if (o.RetryFor > TimeSpan.Zero && missing > 0)
            {
                // Yük yeniden denemeyle koştuysa her başlatma ya oldu ya da hâlâ sürüyordu: bulunamayan workflow kayıptır.
                problems.Add($"{ns}: {missing} workflow bulunamadı (yük --RetryFor ile koştu)");
            }
            replayed += await ReplayAsync(ns, histories, problems) + await ReplayAsync(handlerNs, handlerHistories, problems);
            if (o.MixedNamespaces)
            {
                Console.WriteLine(string.Create(CultureInfo.InvariantCulture,
                    $"verify-ns {o.Scenario} {ns}: beklenen {count}, doğrulanan {verified}, bulunamayan {missing}, sorun {problems.Count - problemsBefore}"));
            }
        }

        foreach (var p in problems.OrderBy(p => p, StringComparer.Ordinal).Take(50))
        {
            Console.WriteLine($"SORUN {p}");
        }
        Console.WriteLine(string.Create(CultureInfo.InvariantCulture,
            $"verify {o.Scenario} {o.RunId}: namespace {n}, doğrulanan run {runOwners.Count}, replay edilen geçmiş {replayed}, sorun {problems.Count}"));
        return problems.IsEmpty ? 0 : 1;
    }

    /// <summary>
    /// Toplu replay, aynı worker seçenekleriyle (bütün yük workflow'ları kayıtlı) ve namespace'in adıyla (işaret denetimi
    /// Workflow.Info.Namespace'e bakar). Replay edilen geçmiş sayısını döner.
    /// </summary>
    private static async Task<int> ReplayAsync(string ns, ConcurrentBag<WorkflowHistory> histories, ConcurrentBag<string> problems)
    {
        if (histories.IsEmpty)
        {
            return 0;
        }
        int replayed = 0;
        var replayer = new WorkflowReplayer(new WorkflowReplayerOptions { Namespace = ns }
            .AddWorkflow<ActivityWorkflow>().AddWorkflow<TimerWorkflow>().AddWorkflow<SignalWorkflow>()
            .AddWorkflow<ChildFanOutWorkflow>().AddWorkflow<HistoryWorkflow>().AddWorkflow<HeartbeatWorkflow>()
            .AddWorkflow<UpdateWorkflow>().AddWorkflow<NexusWorkflow>().AddWorkflow<NexusBackingWorkflow>());
        await foreach (var result in replayer.ReplayWorkflowsAsync(ToAsync(histories)))
        {
            replayed++;
            if (result.ReplayFailure is { } failure)
            {
                problems.Add($"{ns}/{result.History.Id}: replay hatası: {failure.Message}");
            }
        }
        return replayed;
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
    /// Yalıtım: her run kimliği tek bir namespace'te görünür; karışık namespace'te başlama girdisinin ve activity
    /// girdilerinin işareti okunan namespace'tir.
    /// </summary>
    private static void CheckIsolation(ITemporalClient client, string ns, string? marker, string id, List<WorkflowHistory> chain,
        ConcurrentBag<string> problems, ConcurrentDictionary<string, string> runOwners)
    {
        var converter = client.Options.DataConverter.PayloadConverter;
        foreach (var history in chain)
        {
            var started = history.Events.FirstOrDefault()?.WorkflowExecutionStartedEventAttributes;
            if (started is null)
            {
                continue;
            }
            string runId = started.OriginalExecutionRunId;
            if (!runOwners.TryAdd(runId, ns) && runOwners[runId] != ns)
            {
                problems.Add($"{ns}/{id}: run {runId} {runOwners[runId]} namespace'inde de görünüyor");
            }
            if (marker is null)
            {
                continue;
            }
            if (started.Input?.Payloads_.FirstOrDefault() is { } input)
            {
                string? got = converter.ToValue<LoadInput>(input).Namespace;
                if (got != marker)
                {
                    problems.Add($"{ns}/{id} run {runId}: başlama girdisi {got ?? "işaretsiz"} namespace'ine ait");
                }
            }
            foreach (var e in history.Events)
            {
                if (e.ActivityTaskScheduledEventAttributes?.Input?.Payloads_.FirstOrDefault() is { } activityInput)
                {
                    string? got = NamespaceMarker.Of(converter.ToValue<byte[]>(activityInput));
                    if (got != marker)
                    {
                        problems.Add($"{ns}/{id} run {runId}: activity {e.EventId} girdisi {got ?? "işaretsiz"} namespace'ine ait");
                    }
                }
            }
        }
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

    /// <param name="failAttempts">
    /// Hata enjeksiyonu (<see cref="FailureInjection"/>): 0 değilse her activity'nin son başlaması bu kadar hatadan sonraki
    /// deneme olmalı; <see cref="FailureInjection.MaxAttempts"/> ise zincir <c>WorkflowExecutionFailed</c> ile biter.
    /// </param>
    private static void Check(string id, List<WorkflowHistory> chain, string scenario, int expectedSignals, ConcurrentBag<string> problems,
        ConcurrentBag<WorkflowHistory> histories, int failAttempts = 0)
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
            var expected = r < chain.Count - 1 ? EventType.WorkflowExecutionContinuedAsNew
                : failAttempts >= FailureInjection.MaxAttempts ? EventType.WorkflowExecutionFailed : EventType.WorkflowExecutionCompleted;
            if (failAttempts > 0)
            {
                int attempt = Math.Min(failAttempts + 1, FailureInjection.MaxAttempts);
                foreach (var e in events.Where(e => e.ActivityTaskStartedEventAttributes is { } a && a.Attempt != attempt))
                {
                    problems.Add($"{run}: activity başlaması deneme {e.ActivityTaskStartedEventAttributes.Attempt}, beklenen {attempt}");
                }
            }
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
            CountPairs(run, "nexus", events, problems,
                e => e.NexusOperationScheduledEventAttributes is not null,
                e => e.NexusOperationStartedEventAttributes?.ScheduledEventId,
                e => e.NexusOperationCompletedEventAttributes?.ScheduledEventId ?? e.NexusOperationFailedEventAttributes?.ScheduledEventId
                    ?? e.NexusOperationTimedOutEventAttributes?.ScheduledEventId ?? e.NexusOperationCanceledEventAttributes?.ScheduledEventId);
        }
        if (Scenarios.IsNexus(scenario) && chain.Sum(h => h.Events.Count(e => e.EventType == EventType.NexusOperationCompleted)) != 1)
        {
            problems.Add($"{id}: tamamlanan Nexus işlemi 1 değil");
        }
        if (scenario == "nexusasync" && chain.Sum(h => h.Events.Count(e => e.EventType == EventType.NexusOperationStarted)) != 1)
        {
            problems.Add($"{id}: başlayan Nexus işlemi 1 değil");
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
