using Seyir.Protocol.Persistence;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.Failure.V1;
using Temporalio.Api.Protocol.V1;
using Temporalio.Api.Update.V1;

namespace Seyir.Core.Flows;

public enum UpdateMessageKind : byte
{
    Accepted,
    Rejected,
    Completed,
}

/// <summary>Turn'ün bir update mesajının sonucu; motor bunu yazı commit edildikten sonra bekleyenlere verir.</summary>
public readonly record struct UpdateMessageOutcome(string UpdateId, UpdateMessageKind Kind, long AcceptedEventId = 0,
    Failure? Rejection = null, Outcome? Outcome = null);

/// <summary>
/// Update (Temporal: Workflow Update). İstek bellekte bekler (motorun kaydı) ve bir turn'le runner'a mesaj olarak gider;
/// runner kabul eder (WorkflowExecutionUpdateAccepted, istekle birlikte), reddeder (olay yok) ya da sonuç verir
/// (WorkflowExecutionUpdateCompleted). Mesajlar PROTOCOL_MESSAGE komutunun yerinde, kalanlar komutlardan sonra işlenir.
/// Kalıcı durum yalnızca kabul edilmiş update'lerin olay işaretçileridir (<see cref="FlowInfo.Updates"/>).
/// </summary>
public sealed partial class FlowMachine
{
    private const WorkflowTaskFailedCause BadUpdateMessage = WorkflowTaskFailedCause.BadUpdateWorkflowExecutionMessage;

    private List<UpdateMessageOutcome>? _updateOutcomes; // çoğu run'da hiç update yok: gerekince kurulur

    /// <summary>Kabul edilmiş ya da isteği geçmişe yazılmış update'ler (kimlik → olay işaretçileri).</summary>
    public IReadOnlyDictionary<string, UpdateRecord> Updates => Info.Updates;

    /// <summary>Son <see cref="CompleteTurn"/>'ün update mesajlarının sonuçları (sırayla).</summary>
    public IReadOnlyList<UpdateMessageOutcome> LastUpdateOutcomes
    {
        get => (IReadOnlyList<UpdateMessageOutcome>?)_updateOutcomes ?? [];
        private set
        {
            _updateOutcomes?.Clear(); // önceki listeyi tutan çağıran eskisi gibi boş görür
            if (value.Count == 0)
            {
                _updateOutcomes = null;
                return;
            }
            (_updateOutcomes ??= []).AddRange(value);
        }
    }

    /// <summary>İlk turn gecikmesinde (başlatma gecikmesi ya da zincirdeki geri çekilme): turn henüz açılmaz.</summary>
    public bool IsWaitingFirstTurn => Info.FirstTurnTime is not null;

    /// <summary>Bekleyen ya da çalışan turn'ün denemesi (yoksa 0).</summary>
    public int TurnAttempt => Info.Turn?.Attempt ?? 0;

    /// <summary>Update'in runner'a mesaj olarak gönderildiği kimlik (Temporal: "{updateId}/request").</summary>
    public static string UpdateRequestMessageId(string updateId) => updateId + "/request";

    /// <summary>
    /// Bekleyen update'i taşıyacak turn'ü açar (Temporal: update için workflow task). Olabiliyorsa spekülatif turn açılır
    /// (yalnızca bellekte, yazı yok); işlenmemiş olay varsa normal turn. Turn zaten bekliyor ya da çalışıyorsa (update
    /// onunla ya da arkasından gelen turn'le gider) ya da ilk turn gecikmesindeyse (update ilk turn'le gider) yapacak
    /// bir şey yoktur.
    /// </summary>
    public FlowOpResult RequestTurnForUpdate(DateTimeOffset now)
    {
        if (!HasTurns)
        {
            return FlowOpResult.Stale; // standalone activity ve schedule'ın turn'ü yok: workflow işlemleri onlara uygulanmaz
        }
        if (!IsRunning)
        {
            return FlowOpResult.Closed;
        }
        if (Info.Turn is not null || IsWaitingFirstTurn)
        {
            return FlowOpResult.Stale;
        }
        if (CanOpenSpeculative)
        {
            OpenSpeculative(now);
            return FlowOpResult.Ok;
        }
        ScheduleTurn(now, attempt: 1);
        UpdateWaitReasons(now);
        return FlowOpResult.Ok;
    }

    /// <summary>
    /// Mesajları ve PROTOCOL_MESSAGE komutlarını işlenecekleri sırayla doğrular (Temporal: update durum geçişleri ve
    /// mesaj doğrulamaları; hata BadUpdateWorkflowExecutionMessage). Boyut sınırını aşan mesaj run'ı sonlandırır.
    /// </summary>
    private TurnRejection? ValidateMessages(IReadOnlyList<Temporalio.Api.Command.V1.Command> commands, TurnCompletion completion)
    {
        if (completion.Messages.Count == 0 && commands.All(c => c.CommandType != CommandType.ProtocolMessage))
        {
            return null;
        }
        var queue = new MessageQueue(completion.Messages);
        foreach (var m in completion.Messages)
        {
            if (string.IsNullOrEmpty(m.Id) || string.IsNullOrEmpty(m.ProtocolInstanceId))
            {
                return new(BadUpdateMessage, "Message is missing its ID or protocol instance ID.");
            }
            if (m.Body is null)
            {
                return new(BadUpdateMessage, $"Update {m.ProtocolInstanceId} received message with nil body");
            }
            if (m.Body.CalculateSize() > _limits.MaxPayloadBytes)
            {
                return new(BadUpdateMessage, "Message exceeds size limit.", Terminates: true);
            }
        }
        if (queue.HasDuplicates)
        {
            return new(BadUpdateMessage, "Duplicate message ID.");
        }

        var order = new List<Message>(completion.Messages.Count);
        foreach (var command in commands)
        {
            if (command.CommandType != CommandType.ProtocolMessage)
            {
                continue;
            }
            string id = command.ProtocolMessageCommandAttributes.MessageId;
            if (queue.Take(id) is not { } referenced)
            {
                return new(BadUpdateMessage, $"ProtocolMessageCommand referenced absent message ID {id}");
            }
            order.Add(referenced);
        }
        order.AddRange(queue.Remaining());

        var accepted = new HashSet<string>(StringComparer.Ordinal);
        var completed = new HashSet<string>(StringComparer.Ordinal);
        var rejected = new HashSet<string>(StringComparer.Ordinal);
        foreach (var m in order)
        {
            string id = m.ProtocolInstanceId;
            bool known = completion.InFlightUpdates.ContainsKey(id) || IsAdmittedInHistory(id);
            bool alreadyAccepted = (Info.Updates.TryGetValue(id, out var existing) && existing.AcceptedEventId > 0) || accepted.Contains(id);
            if (m.Body.Is(Acceptance.Descriptor))
            {
                var a = m.Body.Unpack<Acceptance>();
                if (a.AcceptedRequestSequencingEventId == 0 || string.IsNullOrEmpty(a.AcceptedRequestMessageId))
                {
                    return new(BadUpdateMessage, $"invalid Acceptance for update {id}: accepted_request_sequencing_event_id and accepted_request_message_id are required");
                }
                if (alreadyAccepted || rejected.Contains(id))
                {
                    return new(BadUpdateMessage, $"invalid state transition attempted for Update {id}: received Acceptance message");
                }
                if (!known && (a.AcceptedRequest is null || InvalidRequest(id, a.AcceptedRequest) is not null))
                {
                    return NotFound(id); // Temporal: yeniden canlandırılamayan update
                }
                accepted.Add(id);
            }
            else if (m.Body.Is(Rejection.Descriptor))
            {
                var r = m.Body.Unpack<Rejection>();
                if (alreadyAccepted || rejected.Contains(id))
                {
                    return new(BadUpdateMessage, $"invalid state transition attempted for Update {id}: received Rejection message");
                }
                if (!known && (r.RejectedRequest is null || InvalidRequest(id, r.RejectedRequest) is not null))
                {
                    return NotFound(id);
                }
                rejected.Add(id);
            }
            else if (m.Body.Is(Response.Descriptor))
            {
                var r = m.Body.Unpack<Response>();
                if (r.Meta?.UpdateId != id || r.Outcome is null)
                {
                    return new(BadUpdateMessage, $"invalid Response for update {id}: meta.update_id and outcome are required");
                }
                bool open = accepted.Contains(id) || (Info.Updates.TryGetValue(id, out var record) && record.AcceptedEventId > 0 && record.CompletedEventId == 0);
                if (!open || !completed.Add(id))
                {
                    return new(BadUpdateMessage, $"invalid state transition attempted for Update {id}: received Response message");
                }
            }
            else
            {
                return new(BadUpdateMessage, $"Message type {m.Body.TypeUrl} not supported");
            }
        }
        return null;

        static TurnRejection NotFound(string id) => new(BadUpdateMessage,
            $"update {id} wasn't found on the server. This is most likely a transient error which will be resolved automatically by retries");
    }

    /// <summary>
    /// Turn'den önce geçmişe yazılmış ama runner'ın ne kabul ne ret ettiği update'ler reddedilir (Temporal: Send isteği nil
    /// olanı da sent yapar, RejectUnprocessed onu UnprocessedUpdate ile reddeder; ör. olayı tanımayan eski worker ya da
    /// zincirleme reset'te replay edilen ret). Uzatılan turn'de atlanır.
    /// </summary>
    private void RejectUnprocessedInHistory(long turnStartedEventId)
    {
        List<string>? unprocessed = null;
        foreach (var (id, record) in Info.Updates)
        {
            if (record.AdmittedEventId > 0 && record.AcceptedEventId == 0 && record.AdmittedEventId < turnStartedEventId)
            {
                (unprocessed ??= []).Add(id);
            }
        }
        foreach (string id in unprocessed ?? [])
        {
            Info.Updates.Remove(id);
            (_updateOutcomes ??= []).Add(new UpdateMessageOutcome(id, UpdateMessageKind.Rejected, Rejection: FlowUpdates.UnprocessedUpdateFailure()));
        }
    }

    /// <summary>Geçmişe yazılmış, kabul bekleyen update sayısı (bekleyen update sınırına sayılır).</summary>
    public int AdmittedInHistoryCount => Info.Updates.Values.Count(r => r.AdmittedEventId > 0 && r.AcceptedEventId == 0);

    /// <summary>İsteği geçmişe yazılmış, henüz kabul edilmemiş update (WorkflowExecutionUpdateAdmitted).</summary>
    public bool IsAdmittedInHistory(string updateId) =>
        Info.Updates.TryGetValue(updateId, out var record) && record.AdmittedEventId > 0 && record.AcceptedEventId == 0;

    /// <summary>
    /// İsteği geçmişe yazar (Temporal: AddWorkflowExecutionUpdateAdmittedEvent; reset'in yeniden uygulaması). Runner isteği
    /// olaydan okur; aynı kimlikli kayıt varsa yazılmaz.
    /// </summary>
    private void AdmitUpdateInHistory(Request request, UpdateAdmittedEventOrigin origin, DateTimeOffset now)
    {
        string id = request.Meta.UpdateId;
        if (Info.Updates.ContainsKey(id))
        {
            return;
        }
        var e = NewEvent(EventType.WorkflowExecutionUpdateAdmitted, now);
        e.WorkflowExecutionUpdateAdmittedEventAttributes = new Temporalio.Api.History.V1.WorkflowExecutionUpdateAdmittedEventAttributes
        {
            Request = request,
            Origin = origin,
        };
        Append(e);
        Info.Updates[id] = new UpdateRecord { AdmittedEventId = e.EventId };
    }

    /// <summary>Update isteğinin doğrulaması (Temporal: validateRequestMsg); geçerliyse null.</summary>
    public static string? InvalidRequest(string updateId, Request? request) =>
        request?.Meta is null ? "Update meta is not set on request."
        : request.Meta.UpdateId != updateId ? "invalid Request: meta.update_id does not match the update."
        : request.Input is null ? "Update input is not set on request."
        : string.IsNullOrEmpty(request.Input.Name) ? "Update name is not set on request."
        : null;

    /// <summary>
    /// Doğrulanmış mesajı uygular. Run aynı turn'de kapandıysa kabul ve sonuç yazılmaz (Temporal: kapanan workflow'da
    /// update iptal edilir); ret yine bildirilir.
    /// </summary>
    private void ApplyMessage(Message message, TurnCompletion completion, DateTimeOffset now)
    {
        string id = message.ProtocolInstanceId;
        if (message.Body.Is(Rejection.Descriptor))
        {
            if (IsAdmittedInHistory(id))
            {
                Info.Updates.Remove(id); // geçmişteki istek reddedildi: kaydı kalmaz (olay yok, Temporal ile aynı)
            }
            (_updateOutcomes ??= []).Add(new UpdateMessageOutcome(id, UpdateMessageKind.Rejected, Rejection: message.Body.Unpack<Rejection>().Failure));
            return;
        }
        if (!IsRunning)
        {
            return;
        }
        if (message.Body.Is(Acceptance.Descriptor))
        {
            var a = message.Body.Unpack<Acceptance>();
            // Geçmişe yazılmış istek kabul olayına yeniden yazılmaz (Temporal: UpdateAdmitted'den sonra AcceptedRequest boş).
            bool inHistory = IsAdmittedInHistory(id);
            var request = inHistory ? null : completion.InFlightUpdates.TryGetValue(id, out var known) ? known : a.AcceptedRequest;
            var e = NewEvent(EventType.WorkflowExecutionUpdateAccepted, now);
            e.WorkflowExecutionUpdateAcceptedEventAttributes = new Temporalio.Api.History.V1.WorkflowExecutionUpdateAcceptedEventAttributes
            {
                ProtocolInstanceId = id,
                AcceptedRequestMessageId = UpdateRequestMessageId(id),
                AcceptedRequestSequencingEventId = a.AcceptedRequestSequencingEventId,
                AcceptedRequest = request,
            };
            Append(e);
            if (inHistory)
            {
                Info.Updates[id].AcceptedEventId = e.EventId;
            }
            else
            {
                Info.Updates[id] = new UpdateRecord { AcceptedEventId = e.EventId };
            }
            (_updateOutcomes ??= []).Add(new UpdateMessageOutcome(id, UpdateMessageKind.Accepted, e.EventId));
            return;
        }
        var response = message.Body.Unpack<Response>();
        var record = Info.Updates[id];
        var done = NewEvent(EventType.WorkflowExecutionUpdateCompleted, now);
        done.WorkflowExecutionUpdateCompletedEventAttributes = new Temporalio.Api.History.V1.WorkflowExecutionUpdateCompletedEventAttributes
        {
            AcceptedEventId = record.AcceptedEventId,
            Meta = response.Meta,
            Outcome = response.Outcome,
        };
        Append(done);
        record.CompletedEventId = done.EventId;
        record.CompletedBatchId = _batchFirstEventId;
        (_updateOutcomes ??= []).Add(new UpdateMessageOutcome(id, UpdateMessageKind.Completed, record.AcceptedEventId, Outcome: response.Outcome));
    }

    /// <summary>Mesajlar gönderildikleri sırayla; kimlikle alınanlar sıradan çıkar.</summary>
    private sealed class MessageQueue
    {
        private readonly List<Message> _messages;
        private readonly HashSet<string> _taken = new(StringComparer.Ordinal);

        public MessageQueue(IReadOnlyList<Message> messages)
        {
            _messages = [.. messages];
            HasDuplicates = messages.Select(m => m.Id).Distinct(StringComparer.Ordinal).Count() != messages.Count;
        }

        public bool HasDuplicates { get; }

        public Message? Take(string id)
        {
            var found = _messages.Find(m => m.Id == id);
            return found is not null && _taken.Add(id) ? found : null;
        }

        public IEnumerable<Message> Remaining() => _messages.Where(m => !_taken.Contains(m.Id));
    }
}
