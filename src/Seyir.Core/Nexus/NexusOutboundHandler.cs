using Google.Protobuf.WellKnownTypes;
using Seyir.Core.Flows;
using Seyir.Core.Lanes;
using Seyir.Core.Ports;
using Seyir.Core.Queues;
using Seyir.Protocol.Node;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.Failure.V1;
using Temporalio.Api.History.V1;
using Temporalio.Api.Nexus.V1;
using Failure = Temporalio.Api.Failure.V1.Failure;

namespace Seyir.Core.Nexus;

/// <summary>Nexus çağrılarının hedefe ulaştığı yol: endpoint kaydı ve hedef task queue'nun lane'i (bu düğümde ya da sahibinde).</summary>
public interface INexusTransport
{
    /// <summary>
    /// İşlem zamanlanırken çözülen endpoint; silinip aynı adla yeniden kurulduysa yenisi. null kesin cevaptır (işlem kalıcı
    /// olarak başarısız olur): emin olunamıyorsa <see cref="RelayUnavailableException"/>.
    /// </summary>
    ValueTask<NexusEndpoint?> FindEndpointAsync(string id, string name, CancellationToken ct);

    /// <summary>
    /// Görevi hedefin worker'ına verir, cevabı <paramref name="timeout"/> kadar bekler. Lane'in sahibine ulaşılamıyorsa
    /// <see cref="LaneUnavailableException"/> (hedefin hatası değildir).
    /// </summary>
    ValueTask<NexusOfferResult> OfferAsync(RealmId realm, string taskQueue, NexusTask task, TimeSpan timeout, CancellationToken ct);
}

/// <summary>
/// Giden kuyruktaki Nexus çağrılarını yapar (Temporal: nexusoperations invocation task executor): işlemi flow'dan, girdiyi
/// zamanlama olayından okur, worker'ın cevabını işlemin sonucu olarak flow'a yazar. Çağrı sırasında flow'un kilidi tutulmaz.
/// </summary>
public sealed class NexusOutboundHandler(FlowEngine engine, INexusTransport transport, OutboundBreakers breakers, int maxResultBytes, TimeProvider time,
    IFlowObserver? observer = null) : IOutboundHandler
{
    /// <summary>Tek çağrının süresi (Temporal: matching'in 11 sn'lik görev süresinden 1 sn pay).</summary>
    public static readonly TimeSpan RequestTimeout = TimeSpan.FromSeconds(10);

    /// <summary>İşleme bundan az süre kaldıysa çağrı yapılmaz, süre dolmuş sayılır (Temporal: minRequestTimeout).</summary>
    public static readonly TimeSpan MinRequestTimeout = TimeSpan.FromSeconds(1.5);

    /// <summary>Eşzamansız işlem jetonunun en büyük boyutu (Temporal: limit.operation.token.length).</summary>
    public const int MaxTokenBytes = 4_096;

    /// <summary>Yazılamayan cevap bu kadar kez daha yazılır; bekleme 100 ms'den iki katına çıkar (toplam ≈3 sn).</summary>
    private const int MaxWriteRetries = 5;

    private static readonly TimeSpan WriteRetryDelay = TimeSpan.FromMilliseconds(100);

    private sealed record Work(NexusOperationInfo Operation, string RealmName);

    public async ValueTask<OutboundResult> CallAsync(OutboundRecord record, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(record);
        if (record.WorkCase == OutboundRecord.WorkOneofCase.None)
        {
            // Bu sürümün tanımadığı çağrı türü. Biçim düzeyi bunu önler (RecordFormats); yine de kayıt silinmesin.
            throw new InvalidOperationException($"Unknown outbound call of {record.FlowId}/{record.RunId}.");
        }
        if (record.WorkCase == OutboundRecord.WorkOneofCase.Cancel)
        {
            return await CancelAsync(record, ct);
        }
        var source = SourceOf(record);
        var work = await engine.ReadAsync(source, m => m.NexusCallOf(record) is { } o ? new Work(o.Clone(), m.Info.RealmName) : null, ct);
        if (work is null)
        {
            return OutboundResult.NotCalled;
        }
        var operation = work.Operation;
        if (await transport.FindEndpointAsync(operation.EndpointId, operation.Endpoint, ct) is not { } endpoint)
        {
            return await RecordAsync(source, record, operation,
                new NexusCallOutcome.Failed(NexusFailures.HandlerFailure(NexusFailures.NotFound, "endpoint not registered")), OutboundResult.NotCalled, ct);
        }
        if (endpoint.TargetRealm is not { } target)
        {
            return await RecordAsync(source, record, operation, new NexusCallOutcome.Failed(
                NexusFailures.HandlerFailure(NexusFailures.NotImplemented, "external endpoints are not supported by this Seyir server yet")), OutboundResult.NotCalled, ct);
        }

        var elapsed = time.GetUtcNow() - operation.ScheduledTime.ToDateTimeOffset();
        // Başlama süresi önceliklidir: çağrı ondan uzun süremez (Temporal ile aynı).
        var (limit, type) = Remaining(operation.ScheduleToStartTimeout, elapsed) is { } toStart
            ? (toStart, TimeoutType.ScheduleToStart)
            : (Remaining(operation.ScheduleToCloseTimeout, elapsed) ?? TimeSpan.MaxValue, TimeoutType.ScheduleToClose);
        if (limit < MinRequestTimeout)
        {
            return await RecordAsync(source, record, operation, new NexusCallOutcome.TimedOut(type), OutboundResult.NotCalled, ct);
        }
        if (await ScheduledEventAsync(source, operation, ct) is not { } scheduled)
        {
            return OutboundResult.NotCalled; // run bu arada silindi
        }
        var task = new NexusTask
        {
            TaskId = Guid.CreateVersion7().ToString(),
            Request = RequestOf(source, work, scheduled),
            OperationTimeout = OperationTimeout(operation, scheduled.NexusOperationScheduledEventAttributes, elapsed),
        };
        var answer = await OfferAsync(work.RealmName, operation.Endpoint, "StartOperation", target, endpoint.Data.Worker.TaskQueue, task,
            limit < RequestTimeout ? limit : RequestTimeout, ct);
        var (outcome, targetFailed) = NexusFailures.Classify(answer, maxResultBytes, MaxTokenBytes, Random.Shared.NextDouble());
        return await RecordAsync(source, record, operation, outcome, targetFailed ? OutboundResult.TargetFailed : OutboundResult.Answered, ct);
    }

    /// <summary>
    /// Başlamış işlemin iptal isteğini handler'a iletir (Temporal: cancelation task executor). Handler işlemi jetonundan tanır;
    /// işlemin sonucu değişmediyse geri çağrıyla yine gelir.
    /// </summary>
    private async ValueTask<OutboundResult> CancelAsync(OutboundRecord record, CancellationToken ct)
    {
        var source = SourceOf(record);
        if (await engine.ReadAsync(source, m => m.NexusCancellationOf(record) is { } o ? new Work(o.Clone(), m.Info.RealmName) : null, ct) is not { } work)
        {
            return OutboundResult.NotCalled;
        }
        var operation = work.Operation;
        async ValueTask<OutboundResult> RecordCancelAsync(Failure? error, bool retry, OutboundResult result)
        {
            double? jitter = retry ? Random.Shared.NextDouble() : null;
            return Recorded(await WriteAsync(source, (m, now) => m.RecordNexusCancellation(record, operation.RequestId, error, jitter, now), ct), record)
                ? result
                : OutboundResult.CellLost;
        }

        if (await transport.FindEndpointAsync(operation.EndpointId, operation.Endpoint, ct) is not { } endpoint)
        {
            return await RecordCancelAsync(NexusFailures.HandlerFailure(NexusFailures.NotFound, "endpoint not registered"), retry: false, OutboundResult.NotCalled);
        }
        if (endpoint.TargetRealm is not { } target)
        {
            return await RecordCancelAsync(NexusFailures.HandlerFailure(NexusFailures.NotImplemented, "external endpoints are not supported by this Seyir server yet"),
                retry: false, OutboundResult.NotCalled);
        }
        var limit = RequestTimeout;
        var type = TimeoutType.Unspecified;
        var now = time.GetUtcNow();
        if (Remaining(operation.StartToCloseTimeout, now - operation.StartedTime.ToDateTimeOffset()) is { } toClose && toClose < limit)
        {
            (limit, type) = (toClose, TimeoutType.StartToClose);
        }
        if (Remaining(operation.ScheduleToCloseTimeout, now - operation.ScheduledTime.ToDateTimeOffset()) is { } total && total < limit)
        {
            (limit, type) = (total, TimeoutType.ScheduleToClose);
        }
        if (limit < MinRequestTimeout)
        {
            return await RecordCancelAsync(new Failure { Message = "operation timed out", TimeoutFailureInfo = new TimeoutFailureInfo { TimeoutType = type } },
                retry: false, OutboundResult.NotCalled);
        }
        if (await ScheduledEventAsync(source, operation, ct) is not { } scheduled)
        {
            return OutboundResult.NotCalled; // run bu arada silindi
        }
        var request = new Request
        {
            ScheduledTime = Timestamp.FromDateTimeOffset(now),
            Endpoint = operation.Endpoint,
            Capabilities = new Request.Types.Capabilities { TemporalFailureResponses = true },
            CancelOperation = new CancelOperationRequest
            {
                Service = operation.Service,
                Operation = operation.Operation,
                OperationToken = operation.OperationToken,
#pragma warning disable CS0612 // eski SDK'lar jetonu bu alandan okur (Temporal da ikisini doldurur)
                OperationId = operation.OperationToken,
#pragma warning restore CS0612
            },
        };
        request.Header.Add(scheduled.NexusOperationScheduledEventAttributes.NexusHeader);
        var answer = await OfferAsync(work.RealmName, operation.Endpoint, "CancelOperation", target, endpoint.Data.Worker.TaskQueue,
            new NexusTask { TaskId = Guid.CreateVersion7().ToString(), Request = request }, limit, ct);
        var (failure, retryable) = NexusFailures.ClassifyCancel(answer);
        return await RecordCancelAsync(failure, retryable, retryable ? OutboundResult.TargetFailed : OutboundResult.Answered);
    }

    private async ValueTask<NexusOfferResult> OfferAsync(string ns, string endpoint, string method, RealmId target, string taskQueue, NexusTask task,
        TimeSpan timeout, CancellationToken ct)
    {
        long start = time.GetTimestamp();
        var answer = await transport.OfferAsync(target, taskQueue, task, timeout, ct);
        observer?.NexusCalled(ns, endpoint, method, NexusFailures.OutcomeTag(answer), time.GetElapsedTime(start));
        return answer;
    }

    public async ValueTask<bool> DeferAsync(OutboundRecord record, OutboundDeferral reason, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(record);
        var delay = OutboundProcessor.DeferDelay(reason, record.DeferAttempt, breakers.OpenDuration, Random.Shared.NextDouble());
        var result = await engine.UpdateAsync(SourceOf(record), (m, now) => m.DeferNexusCall(record, delay, now), ct);
        return Recorded(result, record);
    }

    private async ValueTask<OutboundResult> RecordAsync(FlowRef source, OutboundRecord record, NexusOperationInfo operation, NexusCallOutcome outcome,
        OutboundResult result, CancellationToken ct)
    {
        var written = await WriteAsync(source, (m, now) => m.RecordNexusOutcome(record, operation.RequestId, outcome, now), ct);
        if (written.Status == FlowCallStatus.LimitExceeded)
        {
            // Sonuç flow'un kaydına sığmıyor: yinelenen çağrı da aynı yere varırdı. İşlem küçük bir hatayla biter.
            var tooLarge = new NexusCallOutcome.Failed(new Failure
            {
                Message = "nexus operation result does not fit into the workflow state",
                ServerFailureInfo = new ServerFailureInfo { NonRetryable = true },
            });
            written = await WriteAsync(source, (m, now) => m.RecordNexusOutcome(record, operation.RequestId, tooLarge, now), ct);
        }
        return Recorded(written, record) ? result : OutboundResult.CellLost;
    }

    /// <summary>
    /// Cevabı yazar; geçici yazı hatasında çağrı değil, yalnızca yazı yinelenir (handler'ın eşzamanlı işlemi ikinci kez
    /// çalışmasın). Sonucu bilinmeyen yazı işlenmişse yinelemesi bayattır.
    /// </summary>
    private async ValueTask<FlowCallResult> WriteAsync(FlowRef source, Func<FlowMachine, DateTimeOffset, FlowOpResult> operation, CancellationToken ct)
    {
        for (int attempt = 0; ; attempt++)
        {
            try
            {
                var result = await engine.UpdateAsync(source, operation, ct);
                if (result.Status != FlowCallStatus.Conflict || attempt >= MaxWriteRetries)
                {
                    return result;
                }
            }
            catch (Exception ex) when (attempt < MaxWriteRetries && ex is not (OutOfMemoryException or CellLostException or OperationCanceledException))
            {
            }
            await Task.Delay(WriteRetryDelay * (1 << attempt), time, ct);
        }
    }

    /// <summary>false: cell kaybedildi. Yazılamayan sonuç istisnadır: çağrı aynı istek kimliğiyle yinelenir.</summary>
    private static bool Recorded(FlowCallResult result, OutboundRecord record) => result.Status switch
    {
        FlowCallStatus.Ok or FlowCallStatus.Stale or FlowCallStatus.Closed or FlowCallStatus.NotFound => true,
        FlowCallStatus.CellLost => false,
        FlowCallStatus.Conflict =>
            throw new RelayUnavailableException($"Nexus outcome of {record.FlowId}/{record.RunId} is not recorded yet: {result.Status}."),
        _ => throw new InvalidOperationException($"Nexus outcome of {record.FlowId}/{record.RunId} was not recorded: {result.Status}."),
    };

    private async ValueTask<HistoryEvent?> ScheduledEventAsync(FlowRef source, NexusOperationInfo operation, CancellationToken ct)
    {
        long id = operation.ScheduledEventId;
        var events = await engine.ReadHistoryAsync(source, operation.ScheduledEventBatchId, id + 1, ct);
        return events is null ? null
            : events.FirstOrDefault(e => e.EventId == id)
                ?? throw new InvalidOperationException($"Event {id} of {source.FlowId}/{source.RunId} is missing from the journal.");
    }

    private Request RequestOf(FlowRef source, Work work, HistoryEvent scheduled)
    {
        var attributes = scheduled.NexusOperationScheduledEventAttributes;
        var request = new Request
        {
            ScheduledTime = Timestamp.FromDateTimeOffset(time.GetUtcNow()),
            Endpoint = attributes.Endpoint,
            Capabilities = new Request.Types.Capabilities { TemporalFailureResponses = true },
            StartOperation = new StartOperationRequest
            {
                Service = attributes.Service,
                Operation = attributes.Operation,
                RequestId = work.Operation.RequestId,
                Payload = attributes.Input,
                // Eşzamansız işlemin sonucu bu adrese gelir (RelayTarget).
                Callback = NexusCallbacks.SystemUrl,
                CallbackHeader = { [NexusCallbacks.TokenHeader] = NexusCallbacks.TokenOf(source, work.Operation) },
                Links = { NexusLinks.ToEvent(work.RealmName, source.FlowId, source.RunId.ToString(), scheduled.EventId, scheduled.EventType) },
            },
        };
        request.Header.Add(attributes.NexusHeader);
        return request;
    }

    /// <summary>
    /// İşlemin handler'da sürebileceği süre (<c>operation-timeout</c> başlığı). Kullanıcı başlığı kendisi verdiyse o
    /// geçerlidir.
    /// </summary>
    private static Duration? OperationTimeout(NexusOperationInfo operation, NexusOperationScheduledEventAttributes attributes, TimeSpan elapsed)
    {
        if (attributes.NexusHeader.ContainsKey("operation-timeout"))
        {
            return null;
        }
        var toClose = Remaining(operation.StartToCloseTimeout, TimeSpan.Zero);
        var total = Remaining(operation.ScheduleToCloseTimeout, elapsed);
        var timeout = toClose is { } a && total is { } b ? (a < b ? a : b) : toClose ?? total;
        return timeout is { } t ? Duration.FromTimeSpan(t) : null;
    }

    private static TimeSpan? Remaining(Duration? timeout, TimeSpan elapsed) => timeout is null ? null : timeout.ToTimeSpan() - elapsed;

    private static FlowRef SourceOf(OutboundRecord record) => new(new RealmId(Guid.ParseExact(record.RealmId, "N")), record.FlowId,
        Guid.Parse(record.RunId, System.Globalization.CultureInfo.InvariantCulture));
}
