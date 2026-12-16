using Google.Protobuf;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.History.V1;
using Temporalio.Api.OperatorService.V1;
using Temporalio.Api.WorkflowService.V1;

namespace Seyir.Ui.Services;

/// <summary>Listedeki bir workflow çalıştırması (görünürlük kaydından).</summary>
public sealed record WorkflowRow(
    string WorkflowId, string RunId, string Type, WorkflowExecutionStatus Status, DateTimeOffset? Start, DateTimeOffset? Close, string TaskQueue);

/// <summary>Bir liste sayfası; <see cref="NextPageToken"/> boşsa son sayfa.</summary>
public sealed record WorkflowPage(IReadOnlyList<WorkflowRow> Rows, ByteString NextPageToken)
{
    public bool HasMore => !NextPageToken.IsEmpty;
}

/// <summary>Duruma göre workflow sayıları; <see cref="Total"/> bütün durumların toplamı.</summary>
public sealed record StatusCounts(long Total, IReadOnlyDictionary<WorkflowExecutionStatus, long> ByStatus)
{
    public long Of(WorkflowExecutionStatus status) => ByStatus.GetValueOrDefault(status);
}

/// <summary>Geçmişin bir parçası ve jetonu (anlamı çağırana göre: son sayfanın başı ya da devam noktası).</summary>
public sealed record HistoryRead(IReadOnlyList<HistoryEvent> Events, ByteString LastPageToken);

/// <summary>Namespace özeti (listeleme için).</summary>
public sealed record NamespaceSummary(string Name, string Id, NamespaceState State, string Description, TimeSpan Retention);

/// <summary>
/// Seyir sunucusunun Temporal gRPC API'si üstünde arayüzün kullandığı işlemler. Sunucu hatası
/// <see cref="Grpc.Core.RpcException"/> olarak çağırana geçer (sayfalar mesajını gösterir). Salt-okunur ayarda
/// (<see cref="UiOptions.ReadOnly"/>, verilmezse açık) değiştiren işlemler sunucuya gitmeden reddedilir: düğmeleri
/// gizlemek tek koruma olmasın.
/// </summary>
public sealed partial class SeyirApi(
    WorkflowService.WorkflowServiceClient workflows, OperatorService.OperatorServiceClient operators, TimeSpan? timeout = null, UiOptions? options = null)
{
    private readonly bool _readOnly = (options ?? new UiOptions()).ReadOnly;

    /// <summary>Değiştiren işlemlere izin var mı.</summary>
    public bool ReadOnly => _readOnly;

    private void RequireWritable()
    {
        if (_readOnly)
        {
            throw new InvalidOperationException("Arayüz salt-okunur (Seyir:Ui:ReadOnly); işlemler kapalı.");
        }
    }

    /// <summary>Bir çağrının süre sınırı: duran ya da ulaşılamayan sunucu sayfayı sonsuza dek bekletmesin.</summary>
    public static readonly TimeSpan DefaultTimeout = TimeSpan.FromSeconds(15);

    private DateTime Deadline => DateTime.UtcNow + (timeout ?? DefaultTimeout);

    /// <summary>Operatör servisi (yalnızca okuyan çağrılar; değiştirenler salt-okunur denetiminden geçmeli).</summary>
    private OperatorService.OperatorServiceClient Operators { get; } = operators;

    /// <summary>Silinmemiş namespace'ler, ada göre.</summary>
    public async Task<IReadOnlyList<NamespaceSummary>> ListNamespacesAsync(CancellationToken ct)
    {
        var all = new List<NamespaceSummary>();
        var token = ByteString.Empty;
        do
        {
            var page = await workflows.ListNamespacesAsync(new ListNamespacesRequest { PageSize = 100, NextPageToken = token }, deadline: Deadline, cancellationToken: ct);
            all.AddRange(page.Namespaces.Select(n => new NamespaceSummary(
                n.NamespaceInfo.Name, n.NamespaceInfo.Id, n.NamespaceInfo.State, n.NamespaceInfo.Description,
                n.Config?.WorkflowExecutionRetentionTtl?.ToTimeSpan() ?? TimeSpan.Zero)));
            token = page.NextPageToken;
        }
        while (!token.IsEmpty);
        return [.. all.OrderBy(n => n.Name, StringComparer.Ordinal)];
    }

    /// <summary>Namespace ayrıntısı (Temporal: DescribeNamespace).</summary>
    public async Task<DescribeNamespaceResponse> DescribeNamespaceAsync(string ns, CancellationToken ct) =>
        await workflows.DescribeNamespaceAsync(new DescribeNamespaceRequest { Namespace = ns }, deadline: Deadline, cancellationToken: ct);

    /// <summary>Namespace'in search attribute'ları (Temporal: OperatorService.ListSearchAttributes): kayıtlı özel ve sistem alanları.</summary>
    public async Task<ListSearchAttributesResponse> SearchAttributesAsync(string ns, CancellationToken ct) =>
        await Operators.ListSearchAttributesAsync(new ListSearchAttributesRequest { Namespace = ns }, deadline: Deadline, cancellationToken: ct);

    /// <summary>Kümenin Nexus endpoint'leri, ada göre (Temporal: OperatorService.ListNexusEndpoints).</summary>
    public async Task<IReadOnlyList<Temporalio.Api.Nexus.V1.Endpoint>> ListNexusEndpointsAsync(CancellationToken ct)
    {
        var all = new List<Temporalio.Api.Nexus.V1.Endpoint>();
        var token = ByteString.Empty;
        do
        {
            var page = await Operators.ListNexusEndpointsAsync(new ListNexusEndpointsRequest { PageSize = 100, NextPageToken = token },
                deadline: Deadline, cancellationToken: ct);
            all.AddRange(page.Endpoints);
            token = page.NextPageToken;
        }
        while (!token.IsEmpty);
        return [.. all.OrderBy(e => e.Spec.Name, StringComparer.Ordinal)];
    }

    /// <summary>Görünürlük sorgusuyla (Temporal sorgu dili) bir sayfa workflow.</summary>
    public async Task<WorkflowPage> ListWorkflowsAsync(string ns, string query, int pageSize, ByteString? nextPageToken, CancellationToken ct)
    {
        var response = await workflows.ListWorkflowExecutionsAsync(new ListWorkflowExecutionsRequest
        {
            Namespace = ns,
            Query = query,
            PageSize = pageSize,
            NextPageToken = nextPageToken ?? ByteString.Empty,
        }, deadline: Deadline, cancellationToken: ct);
        var rows = response.Executions.Select(e => new WorkflowRow(
            e.Execution.WorkflowId, e.Execution.RunId, e.Type?.Name ?? "", e.Status,
            e.StartTime?.ToDateTimeOffset(), e.CloseTime?.ToDateTimeOffset(), e.TaskQueue)).ToList();
        return new WorkflowPage(rows, response.NextPageToken);
    }

    /// <summary>Çalıştırmanın ayrıntısı (Temporal: DescribeWorkflowExecution); run ID boşsa güncel run.</summary>
    public async Task<DescribeWorkflowExecutionResponse> DescribeAsync(string ns, string workflowId, string runId, CancellationToken ct) =>
        await workflows.DescribeWorkflowExecutionAsync(new DescribeWorkflowExecutionRequest
        {
            Namespace = ns,
            Execution = new WorkflowExecution { WorkflowId = workflowId, RunId = runId },
        }, deadline: Deadline, cancellationToken: ct);

    /// <summary>
    /// Çalıştırmanın geçmişi, sayfa sayfa (en çok <paramref name="maxEvents"/> olay; fazlası istenmez). Bütün okumanın tek
    /// süre sınırı vardır.
    /// </summary>
    public async Task<IReadOnlyList<HistoryEvent>> HistoryAsync(string ns, string workflowId, string runId, int maxEvents, CancellationToken ct,
        int pageSize = 1000) => (await ReadHistoryAsync(ns, workflowId, runId, maxEvents, ct, pageSize)).Events;

    /// <summary>
    /// Geçmiş ve son sayfanın jetonu (<see cref="HistoryRead.LastPageToken"/>; ilk sayfaysa boş). Canlı izleme bu jetonla
    /// <see cref="WaitHistoryAsync"/> çağırır: son sayfa yeniden okunur ve sunucu devam jetonunu verir (sayfa jetonu sunucunun
    /// opak değeridir, istemci devam noktasını kendisi kuramaz).
    /// </summary>
    public async Task<HistoryRead> ReadHistoryAsync(string ns, string workflowId, string runId, int maxEvents, CancellationToken ct, int pageSize = 1000)
    {
        var deadline = Deadline;
        var events = new List<HistoryEvent>();
        var token = ByteString.Empty;
        ByteString last;
        do
        {
            last = token;
            var page = await workflows.GetWorkflowExecutionHistoryAsync(new GetWorkflowExecutionHistoryRequest
            {
                Namespace = ns,
                Execution = new WorkflowExecution { WorkflowId = workflowId, RunId = runId },
                MaximumPageSize = Math.Min(pageSize, maxEvents - events.Count),
                NextPageToken = token,
            }, deadline: deadline, cancellationToken: ct);
            if (page.History.Events.Count == 0)
            {
                break;
            }
            events.AddRange(page.History.Events);
            token = page.NextPageToken;
        }
        while (!token.IsEmpty && events.Count < maxEvents);
        return new HistoryRead(events.Count > maxEvents ? events[..maxEvents] : events, last);
    }

    /// <summary>Canlı izlemede bir sunucu long poll'unun en uzun süresi (sunucu en çok 20 sn bekler).</summary>
    public static readonly TimeSpan LongPollTimeout = TimeSpan.FromSeconds(25);

    /// <summary>
    /// Temporal: <c>GetWorkflowExecutionHistory</c> + <c>WaitNewEvent</c>. Jetonun gösterdiği yerden sonrası yoksa ve run sürüyorsa
    /// sunucu yeni bir olay (ya da süre dolana kadar) bekler; süre dolarsa boş sayfa ve aynı jeton döner. Dönen jeton boşsa run
    /// kapanmıştır ve olaylar bitmiştir.
    /// </summary>
    public async Task<HistoryRead> WaitHistoryAsync(string ns, string workflowId, string runId, ByteString token, CancellationToken ct)
    {
        var page = await workflows.GetWorkflowExecutionHistoryAsync(new GetWorkflowExecutionHistoryRequest
        {
            Namespace = ns,
            Execution = new WorkflowExecution { WorkflowId = workflowId, RunId = runId },
            NextPageToken = token,
            WaitNewEvent = true,
        }, deadline: DateTime.UtcNow + LongPollTimeout, cancellationToken: ct);
        return new HistoryRead(page.History.Events, page.NextPageToken);
    }

    /// <summary>Kapanmış çalıştırmanın kapanış olayı (geçmişin yalnızca bir kısmı okunduğunda sonuç için); yoksa null.</summary>
    public async Task<HistoryEvent?> CloseEventAsync(string ns, string workflowId, string runId, CancellationToken ct)
    {
        var page = await workflows.GetWorkflowExecutionHistoryAsync(new GetWorkflowExecutionHistoryRequest
        {
            Namespace = ns,
            Execution = new WorkflowExecution { WorkflowId = workflowId, RunId = runId },
            HistoryEventFilterType = HistoryEventFilterType.CloseEvent,
        }, deadline: Deadline, cancellationToken: ct);
        return page.History.Events.Count > 0 ? page.History.Events[^1] : null;
    }

    /// <summary>İşlemlerde sunucuya bildirilen kimlik (geçmişteki olaylarda görünür).</summary>
    public const string Identity = "seyir-ui";

    /// <summary>Temporal: TerminateWorkflowExecution.</summary>
    public async Task TerminateAsync(string ns, string workflowId, string runId, string reason, CancellationToken ct)
    {
        RequireWritable();
        await workflows.TerminateWorkflowExecutionAsync(new TerminateWorkflowExecutionRequest
        {
            Namespace = ns,
            WorkflowExecution = new WorkflowExecution { WorkflowId = workflowId, RunId = runId },
            Reason = reason,
            Identity = Identity,
        }, deadline: Deadline, cancellationToken: ct);
    }

    /// <summary>
    /// Temporal: PauseWorkflowExecution. Aynı <paramref name="requestId"/> ile yeniden denemek (çift tıklama) zaten duraklatılmış
    /// hatası vermez.
    /// </summary>
    public async Task PauseAsync(string ns, string workflowId, string runId, string reason, string requestId, CancellationToken ct)
    {
        RequireWritable();
        await workflows.PauseWorkflowExecutionAsync(new PauseWorkflowExecutionRequest
        {
            Namespace = ns,
            WorkflowId = workflowId,
            RunId = runId,
            Reason = reason,
            Identity = Identity,
            RequestId = requestId,
        }, deadline: Deadline, cancellationToken: ct);
    }

    /// <summary>Temporal: UnpauseWorkflowExecution.</summary>
    public async Task UnpauseAsync(string ns, string workflowId, string runId, string reason, string requestId, CancellationToken ct)
    {
        RequireWritable();
        await workflows.UnpauseWorkflowExecutionAsync(new UnpauseWorkflowExecutionRequest
        {
            Namespace = ns,
            WorkflowId = workflowId,
            RunId = runId,
            Reason = reason,
            Identity = Identity,
            RequestId = requestId,
        }, deadline: Deadline, cancellationToken: ct);
    }

    /// <summary>
    /// Temporal: RequestCancelWorkflowExecution (workflow kendisi iptal komutuyla kapanır). Aynı <paramref name="requestId"/>
    /// ile yeniden denemek (çift tıklama, süre aşımından sonra) tek istek sayılır.
    /// </summary>
    public async Task CancelAsync(string ns, string workflowId, string runId, string reason, string requestId, CancellationToken ct)
    {
        RequireWritable();
        await workflows.RequestCancelWorkflowExecutionAsync(new RequestCancelWorkflowExecutionRequest
        {
            Namespace = ns,
            WorkflowExecution = new WorkflowExecution { WorkflowId = workflowId, RunId = runId },
            Reason = reason,
            Identity = Identity,
            RequestId = requestId,
        }, deadline: Deadline, cancellationToken: ct);
    }

    /// <summary>
    /// Temporal: SignalWorkflowExecution; <paramref name="jsonInput"/> boş değilse tek bir json/plain payload. Aynı
    /// <paramref name="requestId"/> ile yeniden denemek tek signal sayılır.
    /// </summary>
    public async Task SignalAsync(string ns, string workflowId, string runId, string signalName, string? jsonInput, string requestId, CancellationToken ct)
    {
        RequireWritable();
        await workflows.SignalWorkflowExecutionAsync(new SignalWorkflowExecutionRequest
        {
            Namespace = ns,
            WorkflowExecution = new WorkflowExecution { WorkflowId = workflowId, RunId = runId },
            SignalName = signalName,
            Input = PayloadText.JsonPayloads(jsonInput),
            Identity = Identity,
            RequestId = requestId,
        }, deadline: Deadline, cancellationToken: ct);
    }

    /// <summary>
    /// Temporal: ResetWorkflowExecution; yeni run'ın ID'sini döner. Aynı <paramref name="requestId"/> ile yeniden denemek
    /// aynı run'ı döner. <paramref name="reapply"/> noktadan sonraki signal, update ve Nexus sonuçlarından
    /// hangilerinin yeni run'a taşınacağını seçer.
    /// Olaylarda sıfırlayanın kimliği Temporal'daki gibi sunucunun (history-resetter) kimliğidir.
    /// </summary>
    public async Task<string> ResetAsync(string ns, string workflowId, string runId, long workflowTaskFinishEventId, string reason,
        ResetReapply reapply, string requestId, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(reapply);
        RequireWritable();
        var request = new ResetWorkflowExecutionRequest
        {
            Namespace = ns,
            WorkflowExecution = new WorkflowExecution { WorkflowId = workflowId, RunId = runId },
            WorkflowTaskFinishEventId = workflowTaskFinishEventId,
            Reason = reason,
            RequestId = requestId,
            Identity = Identity,
        };
        request.ResetReapplyExcludeTypes.Add(reapply.Excluded());
        return (await workflows.ResetWorkflowExecutionAsync(request, deadline: Deadline, cancellationToken: ct)).RunId;
    }

    /// <summary>Temporal: DeleteWorkflowExecution (çalışıyorsa önce sonlandırılır, silme eşzamansız). Yalnızca bu run silinir.</summary>
    public async Task DeleteAsync(string ns, string workflowId, string runId, CancellationToken ct)
    {
        RequireWritable();
        await workflows.DeleteWorkflowExecutionAsync(new DeleteWorkflowExecutionRequest
        {
            Namespace = ns,
            WorkflowExecution = new WorkflowExecution { WorkflowId = workflowId, RunId = runId },
        }, deadline: Deadline, cancellationToken: ct);
    }

    /// <summary>
    /// Filtreye uyan workflow'ların duruma göre sayısı (<c>filtre GROUP BY ExecutionStatus</c>) ve toplamı. Durum filtresi
    /// <paramref name="filter"/>'a eklenmemelidir: çiplerde her durumun sayısı gösterilir.
    /// </summary>
    public async Task<StatusCounts> CountByStatusAsync(string ns, string filter, CancellationToken ct)
    {
        var response = await workflows.CountWorkflowExecutionsAsync(new CountWorkflowExecutionsRequest
        {
            Namespace = ns,
            Query = WorkflowFilter.GroupByStatus(filter),
        }, deadline: Deadline, cancellationToken: ct);
        var counts = new Dictionary<WorkflowExecutionStatus, long>();
        foreach (var group in response.Groups)
        {
            string name = group.GroupValues.Count > 0 ? group.GroupValues[0].Data.ToStringUtf8().Trim('"') : "";
            if (WorkflowQueries.Parse(name) is { } status)
            {
                counts[status] = counts.GetValueOrDefault(status) + group.Count;
            }
        }
        return new StatusCounts(response.Groups.Count > 0 ? response.Groups.Sum(g => g.Count) : response.Count, counts);
    }

    /// <summary>Sorguya uyan workflow sayısı.</summary>
    public async Task<long> CountWorkflowsAsync(string ns, string query, CancellationToken ct) =>
        (await workflows.CountWorkflowExecutionsAsync(new CountWorkflowExecutionsRequest { Namespace = ns, Query = query }, deadline: Deadline, cancellationToken: ct)).Count;
}
