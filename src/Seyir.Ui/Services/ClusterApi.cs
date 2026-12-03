using Seyir.Protocol.Admin;

namespace Seyir.Ui.Services;

/// <summary>Bir cell'in arayüzde gösterilen durumu.</summary>
public enum CellHealth
{
    /// <summary>Halkadaki sahibi tutuyor, başkası tutmuyor.</summary>
    Settled,

    /// <summary>Devir sürüyor: kimse tutmuyor, başka biri tutuyor ya da eski sahip kirayı bırakıyor.</summary>
    Moving,

    /// <summary>Birden çok düğüm (durdurulmayan) tuttuğunu bildiriyor; yazıları epoch fence'i ayırır.</summary>
    Contested,

    /// <summary>Halkadaki sahip ulaşılamıyor ya da hazır değil: durum bilinmiyor.</summary>
    Unknown,
}

/// <summary>Seyir yönetim servisi (<c>seyir.admin.v1</c>) üstünde arayüzün kullandığı küme bilgisi.</summary>
public sealed class ClusterApi(AdminService.AdminServiceClient admin, TimeSpan? timeout = null)
{
    /// <summary>
    /// Kaydedilmemiş takvimin sonraki anları (<c>PreviewSchedule</c>): sunucu schedule'ı oluştururken olduğu gibi
    /// normalleştirir ve aynı jitter tohumuyla hesaplar. Geçersiz takvim InvalidArgument (doğrulama mesajı).
    /// </summary>
    public async Task<PreviewScheduleResponse> PreviewScheduleAsync(string ns, string scheduleId, Temporalio.Api.Schedule.V1.ScheduleSpec spec, int count,
        CancellationToken ct) =>
        await admin.PreviewScheduleAsync(new PreviewScheduleRequest { Namespace = ns, ScheduleId = scheduleId, Spec = spec, Count = count },
            deadline: DateTime.UtcNow + (timeout ?? SeyirApi.DefaultTimeout), cancellationToken: ct);

    public async Task<DescribeClusterResponse> DescribeAsync(CancellationToken ct) =>
        await admin.DescribeClusterAsync(new DescribeClusterRequest(), deadline: DateTime.UtcNow + (timeout ?? SeyirApi.DefaultTimeout), cancellationToken: ct);

    /// <summary>
    /// Task queue teşhisi (<c>DiagnoseTaskQueue</c>): bulgular sunucuda üretilir, arayüz kural taşımaz. Sunucu bu RPC'yi
    /// tanımıyorsa (eski sürüm) Unimplemented yükselir; çağıran teşhisi gizler.
    /// </summary>
    public async Task<DiagnoseTaskQueueResponse> DiagnoseTaskQueueAsync(string ns, string taskQueue, CancellationToken ct) =>
        await admin.DiagnoseTaskQueueAsync(new DiagnoseTaskQueueRequest { Namespace = ns, TaskQueue = taskQueue },
            deadline: DateTime.UtcNow + (timeout ?? SeyirApi.DefaultTimeout), cancellationToken: ct);

    /// <summary>Workflow teşhisi (<c>DiagnoseWorkflow</c>, "neden takıldı?"); kurallar sunucuda.</summary>
    public async Task<DiagnoseWorkflowResponse> DiagnoseWorkflowAsync(string ns, string workflowId, string runId, CancellationToken ct) =>
        await admin.DiagnoseWorkflowAsync(new DiagnoseWorkflowRequest { Namespace = ns, WorkflowId = workflowId, RunId = runId },
            deadline: DateTime.UtcNow + (timeout ?? SeyirApi.DefaultTimeout), cancellationToken: ct);

    /// <summary>
    /// Küme darboğaz analizi (<c>AnalyzeCluster</c>): bulgular ve düğümlerin yük örnekleri (son 10 dk); kurallar sunucuda.
    /// </summary>
    public async Task<AnalyzeClusterResponse> AnalyzeAsync(CancellationToken ct) =>
        await admin.AnalyzeClusterAsync(new AnalyzeClusterRequest(), deadline: DateTime.UtcNow + (timeout ?? SeyirApi.DefaultTimeout), cancellationToken: ct);

    public static CellHealth HealthOf(CellInfo cell)
    {
        ArgumentNullException.ThrowIfNull(cell);
        int active = cell.Holders.Count(h => !h.Stopping);
        if (active > 1)
        {
            return CellHealth.Contested;
        }
        if (!cell.OwnerKnown)
        {
            return CellHealth.Unknown;
        }
        return cell.Holders.Count == 1 && cell.Holders[0].NodeId == cell.RingOwner && !cell.Holders[0].Stopping
            ? CellHealth.Settled
            : CellHealth.Moving;
    }

    public static string NameOf(CellHealth health) => health switch
    {
        CellHealth.Settled => "Yerinde",
        CellHealth.Moving => "Devrediliyor",
        CellHealth.Contested => "Çakışma",
        _ => "Bilinmiyor",
    };

    /// <summary>Üyenin durumu; kapanış önce gelir (kapanan düğümün bileşenleri sökülmüş olabilir).</summary>
    public static string StateOf(MemberInfo member)
    {
        ArgumentNullException.ThrowIfNull(member);
        return member.Reachability switch
        {
            Reachability.Unreachable => "Ulaşılamadı",
            Reachability.Unsupported => "Eski sürüm",
            Reachability.OtherProcess => "Başka süreç",
            _ when member.Draining => "Kapanıyor",
            _ when !member.Ready => "Hazırlanıyor",
            _ when !member.MembershipFresh => "Üyelik bayat",
            _ when !member.Listed => "Üyelik kaydı yok",
            _ => "Çalışıyor",
        };
    }

    /// <summary>Durumun açıklaması (ipucu).</summary>
    public static string DetailOf(MemberInfo member)
    {
        ArgumentNullException.ThrowIfNull(member);
        return member.Reachability switch
        {
            Reachability.Unreachable => $"İç servisine ulaşılamadı: {member.UnreachableDetail}",
            Reachability.Unsupported => "Düğüm küme durumunu bildiremiyor (DescribeNode'u bilmeyen eski sürüm).",
            Reachability.OtherProcess => $"Adresteki süreç bu üyelik kaydının oturumu değil (yeniden başlatma ya da adres çakışması): {member.UnreachableDetail}",
            _ when !member.Listed => "Bu düğümün canlı üyelik kaydı yok; cell'lerini bırakmış olmalı.",
            _ when !member.MembershipFresh => "Heartbeat'ler başarısız: düğüm hiçbir cell'e sahip sayılmaz.",
            _ => "",
        };
    }
}
