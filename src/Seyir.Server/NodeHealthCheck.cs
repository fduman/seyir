using Microsoft.Extensions.Diagnostics.HealthChecks;
using Seyir.Features.Node;

namespace Seyir.Server;

/// <summary>
/// Düğümün sağlığı (gRPC health servisi): bileşenler kurulu ve düğüm kapanmıyorsa sağlıklı. Üyelik bayatsa da sağlıklı
/// sayılır (istekler kısa süre sonra yeniden denenir); kapanırken sağlıksız, yük dengeleyici yeni istek göndermesin.
/// </summary>
internal sealed class NodeHealthCheck(SeyirNode node) : IHealthCheck
{
    /// <summary>Temporal'ın health servisinde bildirdiği ad.</summary>
    public const string WorkflowService = "temporal.api.workflowservice.v1.WorkflowService";

    public Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
    {
        var snapshot = node.Snapshot();
        return Task.FromResult(snapshot.Ready && !snapshot.Draining
            ? HealthCheckResult.Healthy()
            : HealthCheckResult.Unhealthy(snapshot.Draining ? "Node is draining." : "Node is not ready yet."));
    }
}
