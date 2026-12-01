using Seyir.Protocol.Admin;

namespace Seyir.Ui.Services;

/// <summary>Bir cell'in arayüzde gösterilen durumu.</summary>
public enum CellHealth
{
    /// <summary>Halkadaki sahibi tutuyor.</summary>
    Settled,

    /// <summary>Kimse tutmuyor ya da halkadaki sahibinden başka biri tutuyor (devir sürüyor ya da düğüm ulaşılamıyor).</summary>
    Moving,

    /// <summary>Birden çok düğüm tuttuğunu bildiriyor (kısa süreli olabilir; yazıları epoch fence'i ayırır).</summary>
    Contested,
}

/// <summary>Seyir yönetim servisi (<c>seyir.admin.v1</c>) üstünde arayüzün kullandığı küme bilgisi.</summary>
public sealed class ClusterApi(AdminService.AdminServiceClient admin, TimeSpan? timeout = null)
{
    public async Task<DescribeClusterResponse> DescribeAsync(CancellationToken ct) =>
        await admin.DescribeClusterAsync(new DescribeClusterRequest(), deadline: DateTime.UtcNow + (timeout ?? SeyirApi.DefaultTimeout), cancellationToken: ct);

    public static CellHealth HealthOf(CellInfo cell)
    {
        ArgumentNullException.ThrowIfNull(cell);
        return cell.HostedBy.Count switch
        {
            > 1 => CellHealth.Contested,
            1 when cell.HostedBy[0] == cell.RingOwner => CellHealth.Settled,
            _ => CellHealth.Moving,
        };
    }

    public static string NameOf(CellHealth health) => health switch
    {
        CellHealth.Settled => "Yerinde",
        CellHealth.Moving => "Devrediliyor",
        _ => "Çakışma",
    };
}
