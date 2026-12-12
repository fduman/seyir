using System.Collections.Concurrent;
using System.Security.Cryptography;
using System.Text;
using Google.Protobuf;
using Grpc.Core;
using Seyir.Core;
using Seyir.Core.Flows;
using Seyir.Core.Ports;
using Seyir.Features.Node;
using Temporalio.Api.Common.V1;
using Temporalio.Api.WorkflowService.V1;

namespace Seyir.Features.Batch;

/// <summary>
/// Batch işlerinin yürütücüsü (Temporal: batcher activity'si). İşin cell'ini taşıyan düğümde, işin uyanma alarmıyla
/// başlar: hedefleri sayfa sayfa okur (sorgulu işte görünürlükten, değilse işin hedef listesinden), her hedef için
/// Seyir'in kendi SDK portundaki API'yi çağırır (yönlendirme, doğrulama ve hata eşlemesi normal istekteki gibi) ve her
/// sayfadan sonra ilerlemeyi işin flow'una checkpoint olarak yazar. Checkpoint bir flow yazısıdır: cell başka düğüme
/// geçtiyse yazı düşer ve yürütücü durur; cell bırakılınca yürütücü iptal edilir. Bir sayfanın yarısında durulursa o sayfa
/// sonraki yürütücüde yeniden işlenir (Temporal ile aynı); bu yüzden işlemler tekrara dayanıklı olmalıdır.
/// Bir sayfanın hedefleri hız sınırı içinde eşzamanlı işlenir; eşzamanlılık gecikmeye göre uyarlanır (<see cref="BatchWindow"/>).
/// Sorgulu terminate işi son sayfadan sonra sorguyu çalışanlara daraltıp yeniden tarar (<see cref="MaxRescans"/>).
/// </summary>
public sealed class BatchRunner(Func<WorkflowService.WorkflowServiceClient> client, BatchOptions options, INodeEvents events, TimeProvider? time = null)
    : IBatchWakes
{
    /// <summary>Hedef başına bir çağrının süre sınırı (Temporal: defaultTaskTimeout).</summary>
    public static readonly TimeSpan CallTimeout = TimeSpan.FromSeconds(30);

    /// <summary>Geçici hatada en çok deneme (Temporal: AttemptsOnRetryableError, 50).</summary>
    public const int MaxAttempts = 50;

    /// <summary>En büyük sayfa (Temporal: 1000). Yavaş işte sayfa küçülür: bir sayfa ≈20 sn sürsün, ilerleme kira süresi içinde yazılsın.</summary>
    public const int MaxPageSize = 1000;

    /// <summary>Sorgulu terminate işinde son sayfadan sonra en çok kaç yeniden tarama yapılır.</summary>
    public const int MaxRescans = 3;

    /// <summary>Yeniden taramadan önce beklenen süre: biten workflow'ların kapanışı görünürlüğe yansısın.</summary>
    public static readonly TimeSpan RescanDelay = TimeSpan.FromSeconds(2);

    /// <summary>Hız sınırının biriktirebileceği en çok önde gitme: bundan kısa beklemeler yapılmaz (zamanlayıcı ≈1 ms'den kısa bekleyemez).</summary>
    private static readonly TimeSpan PaceSlack = TimeSpan.FromMilliseconds(10);

    private static readonly TimeSpan MinBackoff = TimeSpan.FromMilliseconds(100);
    private static readonly TimeSpan MaxBackoff = TimeSpan.FromSeconds(5);

    /// <summary>Belirlenimli istek kimliklerinin UUIDv5 ad alanı.</summary>
    private static readonly Guid RequestIdNamespace = new("5f0c8d3e-6a1b-4c2e-9f7d-0b1e2a3c4d5e");

    private readonly TimeProvider _time = time ?? TimeProvider.System;
    private readonly ConcurrentDictionary<FlowRef, Task> _running = new();

    /// <summary>Bu düğümde çalışan yürütücü sayısı (testler ve gözlem).</summary>
    public int Running => _running.Count;

    public void Wake(FlowEngine engine, FlowRef flow, CancellationToken cellToken)
    {
        ArgumentNullException.ThrowIfNull(engine);
        if (cellToken.IsCancellationRequested)
        {
            return;
        }
        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        if (!_running.TryAdd(flow, done.Task))
        {
            return; // zaten çalışıyor
        }
        _ = Task.Run(async () =>
        {
            try
            {
                await RunAsync(engine, flow, cellToken);
            }
            catch (OperationCanceledException) when (cellToken.IsCancellationRequested)
            {
                // cell bırakıldı ya da düğüm kapanıyor
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                events.BatchRunnerFailed(flow.Realm.ToString(), FlowMachine.BatchJobIdOf(flow.FlowId), ex);
            }
            finally
            {
                _running.TryRemove(new KeyValuePair<FlowRef, Task>(flow, done.Task));
                done.SetResult();
            }
        }, CancellationToken.None);
    }

    private async Task RunAsync(FlowEngine engine, FlowRef flow, CancellationToken ct)
    {
        var api = client();
        string jobId = FlowMachine.BatchJobIdOf(flow.FlowId);
        DateTimeOffset nextSlot = _time.GetUtcNow();
        var window = new BatchWindow(Math.Max(1, options.MaxConcurrentOperations), _time);
        while (!ct.IsCancellationRequested)
        {
            var state = await engine.ReadAsync(flow, m => m.IsBatch && m.IsRunning ? m.Info.Batch.Clone() : null, ct);
            if (state is null)
            {
                return; // bitti ya da durduruldu
            }
            var request = state.Request;
            double rate = RateOf(request);
            var interval = double.IsPositiveInfinity(rate) ? TimeSpan.Zero : TimeSpan.FromSeconds(1 / rate);
            int pageSize = (int)Math.Clamp(rate * 20, 1, MaxPageSize);

            IReadOnlyList<Execution> targets;
            ByteString nextToken = ByteString.Empty;
            int nextTarget = state.NextTarget;
            bool last;
            string? failure = null;
            int rescans = state.Rescans;
            if (request.VisibilityQuery.Length > 0)
            {
                var page = await ListAsync(api, request, RescanQueryOf(QueryOf(request), rescans), state.PageToken, pageSize, ct);
                if (page.Error is { } listError)
                {
                    // Sorgu artık geçersiz (ör. search attribute kaldırıldı): iş hatayla kapanır (Temporal: yeniden denenmeyen hata).
                    targets = [];
                    failure = listError;
                    last = true;
                }
                else
                {
                    targets = page.Targets;
                    nextToken = page.Next;
                    last = nextToken.IsEmpty;
                }
            }
            else
            {
                targets = [.. request.TargetExecutions.Skip(state.NextTarget).Take(pageSize)];
                nextTarget = state.NextTarget + targets.Count;
                last = nextTarget >= request.TargetExecutions.Count;
            }

            long succeeded = 0, failed = 0;
            var errors = new List<string>();
            var lastCheck = _time.GetUtcNow();
            var inFlight = new List<Task>();
            bool stopped = false;
            foreach (var target in targets)
            {
                // Hız sınırı (Temporal: worker.BatcherRPS): işlemler eşit aralıklarla başlar.
                var now = _time.GetUtcNow();
                if (nextSlot < now)
                {
                    nextSlot = now;
                }
                if (nextSlot - now > PaceSlack)
                {
                    await Task.Delay(nextSlot - now, _time, ct);
                }
                nextSlot += interval;
                // Pencere doluysa bir işlemin bitmesi beklenir.
                while (inFlight.Count >= window.Limit)
                {
                    var done = await Task.WhenAny(inFlight);
                    inFlight.Remove(done);
                    await done; // beklenmeyen hata sayfayı bırakır (WhenAll'daki gibi); hedef sessizce atlanmaz
                }
                // Durdurulan işte en çok bir saniyelik işlem daha yapılır.
                if (_time.GetUtcNow() - lastCheck >= TimeSpan.FromSeconds(1))
                {
                    lastCheck = _time.GetUtcNow();
                    if (!await engine.ReadAsync(flow, m => m.IsRunning, ct))
                    {
                        stopped = true;
                        break;
                    }
                }
                inFlight.Add(ApplyTimedAsync(target));
            }
            await Task.WhenAll(inFlight);
            if (stopped)
            {
                return;
            }

            async Task ApplyTimedAsync(Execution target)
            {
                long started = _time.GetTimestamp();
                var outcome = await ApplyAsync(api, request, jobId, target, ct);
                window.Record(_time.GetElapsedTime(started), outcome.Retried, failed: outcome.Error is not null);
                lock (errors)
                {
                    if (outcome.Error is null)
                    {
                        succeeded++;
                    }
                    else if (rescans > 0 && outcome.Code == StatusCode.NotFound)
                    {
                        // Yeniden taramada görünürlüğün henüz kapanmış görmediği hedef: ilk geçişte sayıldı.
                    }
                    else
                    {
                        failed++;
                        errors.Add($"{target.BusinessId}: {outcome.Error}");
                    }
                }
            }

            // Sorgulu terminate işinde son sayfa: çalışan kaldıysa (ör. continue-as-new ile kaçan) sorgu daraltılıp yeniden taranır.
            if (last && failure is null && request.VisibilityQuery.Length > 0 && rescans < MaxRescans
                && request.OperationCase == StartBatchOperationRequest.OperationOneofCase.TerminationOperation
                && (rescans == 0 || targets.Count > 0))
            {
                await Task.Delay(RescanDelay, _time, ct);
                if (await CountAsync(api, request.Namespace, RescanQueryOf(request.VisibilityQuery, 1), ct) is > 0)
                {
                    last = false;
                    rescans++;
                }
            }

            var progress = new BatchProgress(succeeded, failed, nextToken, nextTarget, errors, rescans);
            var result = await engine.UpdateAsync(flow, (m, now) => m.CheckpointBatch(state.ProgressVersion, progress, last, now, failure), ct);
            if (result.Status != FlowCallStatus.Ok || last)
            {
                return; // bitti, durduruldu, cell kaybedildi ya da başka bir yürütücü ilerletti
            }
        }
    }

    /// <summary>
    /// İşin hızı: istekteki değer küme tavanıyla tavanlanır; istekte yoksa küme tavanı. İkisi de yoksa sonsuz (hız sınırı yok,
    /// yalnızca pencere).
    /// </summary>
    public static double RateOf(float requested, int clusterMax)
    {
        double max = clusterMax > 0 ? clusterMax : double.PositiveInfinity;
        return requested > 0 ? Math.Min(requested, max) : max;
    }

    private double RateOf(StartBatchOperationRequest request) => RateOf(request.MaxOperationsPerSecond, options.MaxOperationsPerSecond);

    private sealed record Page(IReadOnlyList<Execution> Targets, ByteString Next, string? Error = null);

    private sealed record HistoryPage(IReadOnlyList<Temporalio.Api.History.V1.HistoryEvent> Events, ByteString Next);

    /// <summary>
    /// Yürütücünün sorgusu. Türe göre activity unpause'ta Temporal gibi yalnızca o türde duraklatılmış activity'si olan
    /// workflow'lara daraltılır (Temporal: buildUnpauseActivityVisibilityQuery); describe ve memo kullanıcının sorgusunu
    /// gösterir.
    /// </summary>
    public static string QueryOf(StartBatchOperationRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);
        string query = request.VisibilityQuery;
        if (query.Length == 0 || request.OperationCase != StartBatchOperationRequest.OperationOneofCase.UnpauseActivitiesOperation
            || request.UnpauseActivitiesOperation.ActivityCase != Temporalio.Api.Batch.V1.BatchOperationUnpauseActivities.ActivityOneofCase.Type)
        {
            return query;
        }
        string value = ("property:activityType=" + request.UnpauseActivitiesOperation.Type)
            .Replace("\\", "\\\\", StringComparison.Ordinal).Replace("'", "''", StringComparison.Ordinal);
        return $"{FlowMachine.PauseInfoAttribute} = '{value}' AND ({query})";
    }

    /// <summary>Yeniden taramanın sorgusu: ilk geçişte sorgu olduğu gibi, sonra yalnızca açıklar (çalışan ya da duraklatılmış).</summary>
    public static string RescanQueryOf(string query, int rescans) =>
        rescans == 0 ? query : $"({query}) AND ExecutionStatus IN ('Running', 'Paused')";

    /// <summary>Sorguya uyan sayı; okunamazsa null (yeniden tarama yapılmaz).</summary>
    private async Task<long?> CountAsync(WorkflowService.WorkflowServiceClient api, string ns, string query, CancellationToken ct)
    {
        var (count, _) = await CallAsync(async options =>
            (object)(await api.CountWorkflowExecutionsAsync(new CountWorkflowExecutionsRequest { Namespace = ns, Query = query }, options)).Count, ct);
        return count as long?;
    }

    private async Task<Page> ListAsync(WorkflowService.WorkflowServiceClient api, StartBatchOperationRequest request, string query, ByteString token,
        int pageSize, CancellationToken ct)
    {
        var (page, error) = await CallAsync(async options =>
        {
            if (BatchOperationKinds.TargetsStandaloneActivities(request))
            {
                var activities = await api.ListActivityExecutionsAsync(new ListActivityExecutionsRequest
                {
                    Namespace = request.Namespace, Query = query, PageSize = pageSize, NextPageToken = token,
                }, options);
                return new Page([.. activities.Executions.Select(a => new Execution
                {
                    Type = Temporalio.Api.Enums.V1.ExecutionType.Activity, BusinessId = a.ActivityId, RunId = a.RunId,
                })], activities.NextPageToken);
            }
            var workflows = await api.ListWorkflowExecutionsAsync(new ListWorkflowExecutionsRequest
            {
                Namespace = request.Namespace, Query = query, PageSize = pageSize, NextPageToken = token,
            }, options);
            return new Page([.. workflows.Executions.Select(w => new Execution
            {
                Type = Temporalio.Api.Enums.V1.ExecutionType.Workflow, BusinessId = w.Execution.WorkflowId, RunId = w.Execution.RunId,
            })], workflows.NextPageToken);
        }, ct);
        if (page is not null)
        {
            return page;
        }
        return new Page([], ByteString.Empty, $"listing targets failed: {error}");
    }

    /// <summary>Bir hedefin sonucu: başarıda hata null; <c>Retried</c>: geçici hatayla yeniden denendi (pencere küçülür).</summary>
    private readonly record struct Outcome(string? Error, StatusCode Code, bool Retried);

    /// <summary>Hedefe işlemi uygular; başarıda hata null, kalıcı hatada (ya da denemeler bitince) hatanın özeti.</summary>
    private async Task<Outcome> ApplyAsync(WorkflowService.WorkflowServiceClient api, StartBatchOperationRequest request, string jobId,
        Execution target, CancellationToken ct)
    {
        string ns = request.Namespace;
        var execution = new WorkflowExecution { WorkflowId = target.BusinessId, RunId = target.RunId };
        long resetEventId = 0;
        if (request.OperationCase == StartBatchOperationRequest.OperationOneofCase.ResetOperation)
        {
            var (eventId, resetError) = await ResetEventIdAsync(api, ns, execution, BatchOperationKinds.ResetOptionsOf(request.ResetOperation), ct);
            if (resetError is not null)
            {
                return new Outcome(resetError, StatusCode.Unknown, false);
            }
            resetEventId = eventId;
        }
        var outcome = await CallFullAsync<object>(async options =>
        {
            switch (request.OperationCase)
            {
                case StartBatchOperationRequest.OperationOneofCase.SignalOperation:
                    var signal = request.SignalOperation;
                    await api.SignalWorkflowExecutionAsync(new SignalWorkflowExecutionRequest
                    {
                        Namespace = ns, WorkflowExecution = execution, SignalName = signal.Signal, Input = signal.Input, Header = signal.Header,
                        Identity = signal.Identity, RequestId = RequestIdOf(jobId, target, signal.Signal),
                    }, options);
                    break;
                case StartBatchOperationRequest.OperationOneofCase.ResetOperation:
                    var reset = request.ResetOperation;
                    var resetOptions = BatchOperationKinds.ResetOptionsOf(reset);
                    var resetRequest = new ResetWorkflowExecutionRequest
                    {
                        Namespace = ns, WorkflowExecution = execution, Reason = request.Reason, Identity = reset.Identity,
                        WorkflowTaskFinishEventId = resetEventId, RequestId = RequestIdOf(jobId, target),
#pragma warning disable CS0612 // eski alan: Seyir'in reset'i hâlâ okur
                        ResetReapplyType = resetOptions.ResetReapplyType,
#pragma warning restore CS0612
                    };
                    resetRequest.ResetReapplyExcludeTypes.Add(resetOptions.ResetReapplyExcludeTypes);
                    await api.ResetWorkflowExecutionAsync(resetRequest, options);
                    break;
                case StartBatchOperationRequest.OperationOneofCase.UnpauseActivitiesOperation:
                    var unpause = request.UnpauseActivitiesOperation;
                    var unpauseRequest = new UnpauseActivityRequest
                    {
                        Namespace = ns, Execution = execution, Identity = unpause.Identity, ResetAttempts = unpause.ResetAttempts,
                        ResetHeartbeat = unpause.ResetHeartbeat, Jitter = unpause.Jitter,
                    };
                    if (unpause.ActivityCase == Temporalio.Api.Batch.V1.BatchOperationUnpauseActivities.ActivityOneofCase.Type)
                    {
                        unpauseRequest.Type = unpause.Type;
                    }
                    else
                    {
                        unpauseRequest.UnpauseAll = true;
                    }
                    await api.UnpauseActivityAsync(unpauseRequest, options);
                    break;
                case StartBatchOperationRequest.OperationOneofCase.ResetActivitiesOperation:
                    var resetActivities = request.ResetActivitiesOperation;
                    var resetActivityRequest = new ResetActivityRequest
                    {
                        Namespace = ns, Execution = execution, Identity = resetActivities.Identity, ResetHeartbeat = resetActivities.ResetHeartbeat,
                        KeepPaused = resetActivities.KeepPaused, Jitter = resetActivities.Jitter, RestoreOriginalOptions = resetActivities.RestoreOriginalOptions,
                    };
                    if (resetActivities.ActivityCase == Temporalio.Api.Batch.V1.BatchOperationResetActivities.ActivityOneofCase.Type)
                    {
                        resetActivityRequest.Type = resetActivities.Type;
                    }
                    else
                    {
                        resetActivityRequest.MatchAll = true;
                    }
                    await api.ResetActivityAsync(resetActivityRequest, options);
                    break;
                case StartBatchOperationRequest.OperationOneofCase.UpdateActivityOptionsOperation:
                    var update = request.UpdateActivityOptionsOperation;
                    var updateRequest = new UpdateActivityOptionsRequest
                    {
                        Namespace = ns, Execution = execution, Identity = update.Identity, ActivityOptions = update.ActivityOptions,
                        UpdateMask = update.UpdateMask, RestoreOriginal = update.RestoreOriginal,
                    };
                    if (update.ActivityCase == Temporalio.Api.Batch.V1.BatchOperationUpdateActivityOptions.ActivityOneofCase.Type)
                    {
                        updateRequest.Type = update.Type;
                    }
                    else
                    {
                        updateRequest.MatchAll = true;
                    }
                    await api.UpdateActivityOptionsAsync(updateRequest, options);
                    break;
                case StartBatchOperationRequest.OperationOneofCase.CancelActivitiesOperation:
                    var cancelActivity = request.CancelActivitiesOperation;
                    await api.RequestCancelActivityExecutionAsync(new RequestCancelActivityExecutionRequest
                    {
                        Namespace = ns, ActivityId = target.BusinessId, RunId = target.RunId, Identity = cancelActivity.Identity,
                        Reason = string.IsNullOrEmpty(cancelActivity.Reason) ? request.Reason : cancelActivity.Reason, RequestId = RequestIdOf(jobId, target),
                    }, options);
                    break;
                case StartBatchOperationRequest.OperationOneofCase.TerminateActivitiesOperation:
                    var terminateActivity = request.TerminateActivitiesOperation;
                    await api.TerminateActivityExecutionAsync(new TerminateActivityExecutionRequest
                    {
                        Namespace = ns, ActivityId = target.BusinessId, RunId = target.RunId, Identity = terminateActivity.Identity,
                        Reason = string.IsNullOrEmpty(terminateActivity.Reason) ? request.Reason : terminateActivity.Reason, RequestId = RequestIdOf(jobId, target),
                    }, options);
                    break;
                case StartBatchOperationRequest.OperationOneofCase.DeleteActivitiesOperation:
                    await api.DeleteActivityExecutionAsync(new DeleteActivityExecutionRequest
                    {
                        Namespace = ns, ActivityId = target.BusinessId, RunId = target.RunId,
                    }, options);
                    break;
                case StartBatchOperationRequest.OperationOneofCase.TerminationOperation:
                    var terminate = request.TerminationOperation;
                    await api.TerminateWorkflowExecutionAsync(new TerminateWorkflowExecutionRequest
                    {
                        Namespace = ns, WorkflowExecution = execution, Reason = request.Reason, Details = terminate.Details, Identity = terminate.Identity,
                    }, options);
                    break;
                case StartBatchOperationRequest.OperationOneofCase.CancellationOperation:
                    await api.RequestCancelWorkflowExecutionAsync(new RequestCancelWorkflowExecutionRequest
                    {
                        Namespace = ns, WorkflowExecution = execution, Reason = request.Reason, Identity = request.CancellationOperation.Identity,
                        RequestId = RequestIdOf(jobId, target),
                    }, options);
                    break;
                case StartBatchOperationRequest.OperationOneofCase.DeletionOperation:
                    await api.DeleteWorkflowExecutionAsync(new DeleteWorkflowExecutionRequest { Namespace = ns, WorkflowExecution = execution }, options);
                    break;
                default:
                    throw new RpcException(new Status(StatusCode.Unimplemented, $"Batch operation {request.OperationCase} is not supported."));
            }
            return true;
        }, ct);
        return new Outcome(outcome.Error, outcome.Code, outcome.Retried);
    }

    /// <summary>
    /// Reset noktası (Temporal: batcher'ın getResetEventIDByType): verilen olay kimliği; ilk workflow task'ta ilk
    /// <c>WorkflowTaskCompleted</c>, son workflow task'ta sonuncusu; hiç tamamlanan workflow task yoksa (Temporal gibi)
    /// ilk/son <c>WorkflowTaskStarted</c> (Seyir'in reset'i yalnızca turn sonu olaylarını kabul eder: o hedef hatalı sayılır).
    /// </summary>
    private async Task<(long EventId, string? Error)> ResetEventIdAsync(WorkflowService.WorkflowServiceClient api, string ns,
        WorkflowExecution execution, ResetOptions options, CancellationToken ct)
    {
        if (options.TargetCase == ResetOptions.TargetOneofCase.WorkflowTaskId)
        {
            return (options.WorkflowTaskId, null);
        }
        bool first = options.TargetCase == ResetOptions.TargetOneofCase.FirstWorkflowTask;
        long started = 0;
        ByteString token = ByteString.Empty;
        do
        {
            var (events, error) = await CallAsync(async call =>
            {
                if (first)
                {
                    var page = await api.GetWorkflowExecutionHistoryAsync(new GetWorkflowExecutionHistoryRequest
                    {
                        Namespace = ns, Execution = execution, NextPageToken = token,
                    }, call);
                    return new HistoryPage(page.History?.Events ?? [], page.NextPageToken);
                }
                var reverse = await api.GetWorkflowExecutionHistoryReverseAsync(new GetWorkflowExecutionHistoryReverseRequest
                {
                    Namespace = ns, Execution = execution, NextPageToken = token,
                }, call);
                return new HistoryPage(reverse.History?.Events ?? [], reverse.NextPageToken);
            }, ct);
            if (events is null)
            {
                return (0, error);
            }
            foreach (var e in events.Events)
            {
                if (e.EventType == Temporalio.Api.Enums.V1.EventType.WorkflowTaskCompleted)
                {
                    return (e.EventId, null);
                }
                if (e.EventType == Temporalio.Api.Enums.V1.EventType.WorkflowTaskStarted && started == 0)
                {
                    started = e.EventId;
                }
            }
            token = events.Next;
        }
        while (!token.IsEmpty);
        return started > 0 ? (started, null) : (0, "no workflow task to reset to");
    }

    /// <summary>
    /// Çağrıyı süre sınırıyla yapar, geçici hatada geri çekilerek (en çok <see cref="MaxAttempts"/>) yeniden dener. Kalıcı
    /// hata (ör. <c>InvalidArgument</c>, <c>NotFound</c>) hemen döner (sonuç null, hata özeti dolu).
    /// </summary>
    private async Task<(T? Result, string? Error)> CallAsync<T>(Func<CallOptions, Task<T>> call, CancellationToken ct) where T : class
    {
        var result = await CallFullAsync(call, ct);
        return (result.Result, result.Error);
    }

    private readonly record struct CallResult<T>(T? Result, string? Error, StatusCode Code, bool Retried);

    private async Task<CallResult<T>> CallFullAsync<T>(Func<CallOptions, Task<T>> call, CancellationToken ct) where T : class
    {
        var backoff = MinBackoff;
        for (int attempt = 1; ; attempt++)
        {
            try
            {
                return new CallResult<T>(await call(new CallOptions(deadline: _time.GetUtcNow().UtcDateTime + CallTimeout, cancellationToken: ct)),
                    null, StatusCode.OK, attempt > 1);
            }
            catch (RpcException ex) when (!ct.IsCancellationRequested)
            {
                string summary = $"{ex.StatusCode}: {ex.Status.Detail}";
                if (!IsTransient(ex.StatusCode) || attempt >= MaxAttempts)
                {
                    return new CallResult<T>(null, summary, ex.StatusCode, attempt > 1);
                }
            }
            await Task.Delay(backoff, _time, ct);
            backoff = backoff * 2 < MaxBackoff ? backoff * 2 : MaxBackoff;
        }
    }

    private static bool IsTransient(StatusCode code) => code is StatusCode.Unavailable or StatusCode.DeadlineExceeded
        or StatusCode.ResourceExhausted or StatusCode.Aborted or StatusCode.Internal or StatusCode.Unknown or StatusCode.Cancelled;

    /// <summary>
    /// Hedefin belirlenimli istek kimliği (Temporal: deterministicRequestID, SHA-1 UUID): yürütücü bir sayfayı yeniden işlerse
    /// aynı istek tekilleşir.
    /// </summary>
    public static string RequestIdOf(string jobId, Execution target, string? extra = null)
    {
        ArgumentNullException.ThrowIfNull(target);
        return UuidV5(RequestIdNamespace, $"{jobId}\u001F{(int)target.Type}\u001F{target.BusinessId}\u001F{target.RunId}\u001F{extra}").ToString();
    }

    /// <summary>RFC 4122 sürüm 5 (SHA-1, ad tabanlı) UUID.</summary>
    internal static Guid UuidV5(Guid ns, string name)
    {
        Span<byte> nsBytes = stackalloc byte[16];
        ns.TryWriteBytes(nsBytes, bigEndian: true, out _);
        byte[] nameBytes = Encoding.UTF8.GetBytes(name);
        byte[] input = new byte[16 + nameBytes.Length];
        nsBytes.CopyTo(input);
        nameBytes.CopyTo(input, 16);
#pragma warning disable CA5350 // SHA-1 burada güvenlik için değil, RFC 4122 v5 tanımı gereği
        byte[] hash = SHA1.HashData(input);
#pragma warning restore CA5350
        hash[6] = (byte)((hash[6] & 0x0F) | 0x50);
        hash[8] = (byte)((hash[8] & 0x3F) | 0x80);
        return new Guid(hash.AsSpan(0, 16), bigEndian: true);
    }
}
