using Seyir.Core.Flows;

namespace Seyir.Core.Ports;

/// <summary>
/// Motorun commit edilmiş işlemlerden çıkardığı gözlemleri dışarı verdiği port (metrik için). Çekirdek metrik kitaplığı
/// bilmez; composition root bunu Meter'a bağlar. Uygulamalar hızlı olmalı ve istisna fırlatmamalıdır: çağrılar flow
/// kilidi altında, sıcak yoldadır.
/// </summary>
public interface IFlowObserver
{
    /// <summary>Bir işlem commit edildi; <paramref name="observations"/> boş değil.</summary>
    void Observed(string ns, string workflowType, string taskQueue, IReadOnlyList<FlowObservation> observations);

    /// <summary>Bellekteki spekülatif turn yazılamadan kayboldu (yazı yeniden denendi, cell kaybedildi ya da işlem yarıda kaldı).</summary>
    void SpeculativeTurnLost(string ns);

    /// <summary>Bir Nexus çağrısı yapıldı (Temporal: nexus_outbound_requests). Çağrı yapılmadan biten deneme bildirilmez.</summary>
    /// <param name="method">StartOperation ya da CancelOperation.</param>
    /// <param name="outcome">successful, pending, request-timeout, handler-error:TÜR, operation-unsuccessful:failed|canceled.</param>
    void NexusCalled(string ns, string endpoint, string method, string outcome, TimeSpan elapsed);
}

/// <summary>Hiçbir şey yapmayan uygulama (testler ve varsayılan).</summary>
public sealed class NullFlowObserver : IFlowObserver
{
    public static readonly NullFlowObserver Instance = new();

    private NullFlowObserver()
    {
    }

    public void Observed(string ns, string workflowType, string taskQueue, IReadOnlyList<FlowObservation> observations)
    {
    }

    public void SpeculativeTurnLost(string ns)
    {
    }

    public void NexusCalled(string ns, string endpoint, string method, string outcome, TimeSpan elapsed)
    {
    }
}
