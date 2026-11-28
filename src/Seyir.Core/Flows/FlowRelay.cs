using System.Globalization;
using Seyir.Protocol.Node;

namespace Seyir.Core.Flows;

/// <summary>
/// Relay'in hedef flow'a ulaşma yolu (Temporal: history client). Hedef cell bu düğümdeyse yerel motor, değilse sahibine
/// iç RPC; iki yol da hedefte <see cref="RelayTarget.ApplyAsync"/>'i çalıştırır.
/// </summary>
public interface IRelayTransport
{
    /// <summary>
    /// Kalıcı sonucu döner. Hedefe şu an ulaşılamıyorsa (sahip bilinmiyor, cell devrediliyor, düğüm yanıt vermiyor)
    /// <see cref="RelayUnavailableException"/>: kuyruk aynı işi yeniden dener, istek kimliği tekrarı engeller.
    /// </summary>
    ValueTask<DeliverOutcome> DeliverAsync(Delivery delivery, CancellationToken ct);
}

/// <summary>Hedef flow'a şu an ulaşılamıyor; geçici, yeniden denenir (park sayacına girmez).</summary>
public sealed class RelayUnavailableException(string message, Exception? inner = null) : Exception(message, inner);

/// <summary>
/// Teslimin hedef cell'de uygulanması (Temporal: history SignalWorkflowExecution / RequestCancelWorkflowExecution'ın
/// ExternalWorkflowExecution'lı yolu). Kimlik "history-service"tir.
/// - Signal: aynı istek kimliği daha önce kabul edildiyse teslim edildi sayılır (hedef sonradan kapanmış olsa bile);
///   kapanmış ya da bulunamayan hedef "bulunamadı"; signal sınırı dolmuşsa kalıcı ret.
/// - İptal: kapanmış hedefe iptal isteği Temporal'daki gibi başarılıdır; zaten istenmişse yeniden yazılmaz.
/// - child_workflow_only: hedef gönderenin child'ı değilse "bulunamadı".
/// </summary>
public static class RelayTarget
{
    public static async ValueTask<DeliverOutcome> ApplyAsync(FlowEngine engine, Delivery delivery, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(engine);
        ArgumentNullException.ThrowIfNull(delivery);
        var realm = new RealmId(Guid.ParseExact(delivery.RealmId, "N"));
        bool isSignal = delivery.WorkCase switch
        {
            Delivery.WorkOneofCase.Signal => true,
            Delivery.WorkOneofCase.Cancel => false,
            _ => throw new ArgumentException("Delivery carries no work.", nameof(delivery)),
        };

        FlowOpResult Signal(FlowMachine m, DateTimeOffset now)
        {
            if (m.IsSignalAccepted(delivery.RequestId))
            {
                return FlowOpResult.Ok;
            }
            if (!m.IsRunning)
            {
                return FlowOpResult.Closed;
            }
            if (delivery.ChildWorkflowOnly && !m.IsChildOf(delivery.Source))
            {
                return FlowOpResult.Stale;
            }
            var s = delivery.Signal;
            return m.Signal(s.Name, s.Input, s.Header, FlowMachine.ServerIdentity, delivery.RequestId, now, delivery.Source);
        }

        FlowOpResult Cancel(FlowMachine m, DateTimeOffset now)
        {
            if (!m.IsRunning)
            {
                return FlowOpResult.Closed;
            }
            if (delivery.ChildWorkflowOnly && !m.IsChildOf(delivery.Source))
            {
                return FlowOpResult.Stale;
            }
            return m.RequestCancel(delivery.Cancel.Reason, FlowMachine.ServerIdentity, now, delivery.SourceInitiatedEventId, delivery.Source);
        }

        Func<FlowMachine, DateTimeOffset, FlowOpResult> op = isSignal ? Signal : Cancel;
        var result = string.IsNullOrEmpty(delivery.RunId)
            ? await engine.UpdateCurrentAsync(realm, delivery.FlowId, op, ct)
            : await engine.UpdateAsync(new FlowRef(realm, delivery.FlowId, Guid.Parse(delivery.RunId, CultureInfo.InvariantCulture)), op, ct);

        return result.Status switch
        {
            FlowCallStatus.Ok => DeliverOutcome.Delivered,
            FlowCallStatus.Closed => isSignal ? DeliverOutcome.NotFound : DeliverOutcome.Delivered,
            FlowCallStatus.NotFound or FlowCallStatus.Stale => DeliverOutcome.NotFound,
            FlowCallStatus.Invalid when isSignal => DeliverOutcome.SignalLimitExceeded, // Temporal: InvalidArgument -> SignalCountLimitExceeded
            // Geçici: gelen kutusu dolu, cell el değiştirdi, yazı çakıştı.
            FlowCallStatus.LimitExceeded or FlowCallStatus.CellLost or FlowCallStatus.Conflict =>
                throw new RelayUnavailableException($"Delivery to {delivery.FlowId} is not possible yet: {result.Status}."),
            _ => throw new InvalidOperationException($"Delivery to {delivery.FlowId} failed: {result.Status}."),
        };
    }
}
