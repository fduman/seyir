using System.Globalization;
using Google.Protobuf;
using Seyir.Core.Cells;
using Seyir.Core.Ports;
using Seyir.Core.Queues;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.History.V1;

namespace Seyir.Core.Flows;

/// <summary>Bir journal düğümü: ilk olayın ID'si (düğüm anahtarı) ve Temporal History baytları.</summary>
public readonly record struct JournalNodeBatch(long NodeId, Blob Events);

/// <summary>Desteklenmeyen (daha yeni ya da bilinmeyen) bir blob formatı okundu.</summary>
public sealed class UnsupportedBlobFormatException(string message) : Exception(message);

/// <summary>
/// <see cref="FlowMachine"/> ile store kayıtları arasındaki çeviri. Store'lar baytları bilmez; makine store'u bilmez.
/// Yazar yalnızca güncel formatı (<see cref="Current"/>) yazar; okuyucu desteklenen bütün sürümleri okur.
/// </summary>
public static class FlowCodec
{
    public static readonly BlobFormat Current = new(BlobFormat.Protobuf, 1);

    public static Blob Encode(IMessage message)
    {
        ArgumentNullException.ThrowIfNull(message);
        return new Blob(message.ToByteArray(), Current);
    }

    public static T Decode<T>(Blob blob, MessageParser<T> parser) where T : IMessage<T>
    {
        ArgumentNullException.ThrowIfNull(parser);
        if (blob.Format.Codec != BlobFormat.Protobuf || blob.Format.Version is < 1 or > 1)
        {
            throw new UnsupportedBlobFormatException(
                $"{typeof(T).Name}: blob format {blob.Format.Codec}/{blob.Format.Version} is not supported by this version.");
        }
        return parser.ParseFrom(blob.Data.Span);
    }

    /// <summary>Journal düğümünün içeriği: Temporal'ın History mesajı (doğruluk kuralı 5: olaylar Temporal proto baytlarıdır).</summary>
    public static Blob EncodeEvents(IEnumerable<HistoryEvent> events)
    {
        var history = new History();
        history.Events.AddRange(events);
        return Encode(history);
    }

    public static IReadOnlyList<HistoryEvent> DecodeEvents(Blob blob) => Decode(blob, History.Parser).Events;

    /// <summary>
    /// Bir yazının journal txn ID'si: biletin ilk ID'leri (düğüm başına bir). Task ID'leriyle aynı epoch bloğundan
    /// geldiği için cell içinde artandır; aynı düğümün sonraki bir yeniden yazısı daha yüksek txn alır ve zincirde onu geçer.
    /// </summary>
    public static long TxnIdOf(WriteTicket ticket, int node = 0) => ticket.Start + node;

    /// <summary>Tek journal düğümlü bir yazı için gereken ID sayısı: txn + her task için bir.</summary>
    public static int IdsNeeded(IReadOnlyCollection<PendingTask> tasks)
    {
        ArgumentNullException.ThrowIfNull(tasks);
        return tasks.Count + 1;
    }

    /// <summary>Yazının en erken alarmı (bilet istenirken CellContext'e verilir; kural 2).</summary>
    public static DateTimeOffset? EarliestAlarm(IEnumerable<PendingTask> tasks)
    {
        ArgumentNullException.ThrowIfNull(tasks);
        DateTimeOffset? earliest = null;
        foreach (var t in tasks)
        {
            if (t.Kind == CellQueueKind.Alarm && (earliest is null || t.FireAt < earliest))
            {
                earliest = t.FireAt;
            }
        }
        return earliest;
    }

    /// <summary>Tek journal düğümlü yazı: task'lar txn'den sonraki ID'leri alır (bkz. <see cref="AssignKeys(IReadOnlyList{PendingTask}, WriteTicket, long)"/>).</summary>
    public static IReadOnlyList<QueuedTask> AssignKeys(IReadOnlyList<PendingTask> tasks, WriteTicket ticket)
    {
        ArgumentNullException.ThrowIfNull(tasks);
        if (ticket.End - ticket.Start != IdsNeeded(tasks))
        {
            throw new ArgumentException($"Ticket covers {ticket.End - ticket.Start} IDs but {IdsNeeded(tasks)} are needed.", nameof(ticket));
        }
        return AssignKeys(tasks, ticket, ticket.Start + 1);
    }

    /// <summary>
    /// Bekleyen task'lara biletten <paramref name="firstTaskId"/>'den başlayan ID'leri verir. Hemen kuyrukların (dispatch, relay) anahtarı (0, id);
    /// alarm anahtarı (ateşleme zamanı, id), ateşleme zamanı en az <see cref="WriteTicket.AlarmFloorTicks"/> (okuyucunun
    /// geçtiği bir zamana yazılan alarm kaybolmasın).
    /// </summary>
    public static IReadOnlyList<QueuedTask> AssignKeys(IReadOnlyList<PendingTask> tasks, WriteTicket ticket, long firstTaskId)
    {
        ArgumentNullException.ThrowIfNull(tasks);
        if (firstTaskId < ticket.Start || firstTaskId + tasks.Count > ticket.End)
        {
            throw new ArgumentException($"Task IDs [{firstTaskId}, {firstTaskId + tasks.Count}) are outside the ticket [{ticket.Start}, {ticket.End}).", nameof(firstTaskId));
        }
        var queued = new QueuedTask[tasks.Count];
        for (int i = 0; i < tasks.Count; i++)
        {
            var t = tasks[i];
            long fireAt = t.Kind == CellQueueKind.Alarm ? Math.Max(t.FireAt.UtcTicks, ticket.AlarmFloorTicks) : 0;
            queued[i] = new QueuedTask(t.Kind, new QueueKey(fireAt, firstTaskId + i), Encode(t.Record));
        }
        return queued;
    }

    /// <summary>
    /// Yazının olaylarını en fazla <paramref name="maxNodeBytes"/> baytlık journal düğümlerine böler (büyük bir gelen
    /// kutusu flush'ı tek düğüm sınırını aşmasın). Turn'ü kapatan olaylar (Completed, Failed, TimedOut) her zaman yeni
    /// bir düğüm başlatır (Temporal: FlushAndCreateNewBatch): reset bu olaylarda dalı çatallar ve çatal düğüm sınırına
    /// düşmeli. Tek bir olay sınırı aşıyorsa null: gerçek bir sınır ihlali.
    /// </summary>
    public static IReadOnlyList<JournalNodeBatch>? SplitEvents(IReadOnlyList<HistoryEvent> events, int maxNodeBytes)
    {
        ArgumentNullException.ThrowIfNull(events);
        var nodes = new List<JournalNodeBatch>();
        var current = new History();
        int size = 0;
        foreach (var e in events)
        {
            int eventSize = e.CalculateSize();
            int framed = eventSize + CodedOutputStream.ComputeLengthSize(eventSize) + 1; // alan etiketi + uzunluk
            if (framed > maxNodeBytes)
            {
                return null;
            }
            if (current.Events.Count > 0 && (size + framed > maxNodeBytes || ClosesTurn(e)))
            {
                nodes.Add(new JournalNodeBatch(current.Events[0].EventId, Encode(current)));
                current = new History();
                size = 0;
            }
            current.Events.Add(e);
            size += framed;
        }
        if (current.Events.Count > 0)
        {
            nodes.Add(new JournalNodeBatch(current.Events[0].EventId, Encode(current)));
        }
        return nodes;
    }

    /// <summary>Turn'ü kapatan olay: reset noktası olabilir, bu yüzden düğüm başıdır.</summary>
    public static bool ClosesTurn(HistoryEvent e)
    {
        ArgumentNullException.ThrowIfNull(e);
        return e.EventType is EventType.WorkflowTaskCompleted or EventType.WorkflowTaskFailed or EventType.WorkflowTaskTimedOut;
    }

    public static FlowRef RefOf(FlowInfo info)
    {
        ArgumentNullException.ThrowIfNull(info);
        return new FlowRef(
            new RealmId(Guid.ParseExact(info.RealmId, "N")),
            info.FlowId,
            Guid.Parse(info.RunId, CultureInfo.InvariantCulture));
    }

    /// <summary>Spekülatif turn kalıcı yazılamaz (yazıdan önce normal turn'e çevrilmiş olmalı).</summary>
    private static void ThrowIfSpeculative(FlowInfo info)
    {
        if (info.Turn is { Speculative: true })
        {
            throw new InvalidOperationException($"Run {info.RunId} has a speculative turn; it must be converted before it is written.");
        }
    }

    /// <summary>Yeni bir run'ın tam kaydı (sürüm 1).</summary>
    public static FlowSnapshot ToSnapshot(FlowMachine machine, IReadOnlyList<QueuedTask> tasks)
    {
        ArgumentNullException.ThrowIfNull(machine);
        ArgumentNullException.ThrowIfNull(tasks);
        var info = machine.Info;
        ThrowIfSpeculative(info);
        return new FlowSnapshot(
            RefOf(info),
            info.CreateRequestId,
            RunStatus(machine),
            info.Status,
            info.StartTime.ToDateTimeOffset(),
            StateVersion: 1,
            NextEntryId: machine.NextEventId,
            info.LastWriteVersion,
            Encode(info),
            machine.Steps.ToDictionary(kv => kv.Key, kv => EncodeStep(kv.Value)),
            machine.Alarms.ToDictionary(kv => kv.Key, kv => Encode(kv.Value), StringComparer.Ordinal),
            machine.Links.ToDictionary(kv => kv.Key, kv => Encode(kv.Value)),
            tasks)
        {
            JournalTreeId = new Guid(info.JournalTreeId.Span),
            StepInputs = EncodeInputs(machine, machine.Steps.Keys),
        };
    }

    /// <summary>
    /// Birikmiş değişikliklerin delta yazısı. Silinen bir parça aynı yazıda yeniden eklenmişse (aynı timer ID'si) yalnızca
    /// upsert yazılır; makine zaten iki kümeyi ayrık tutar.
    /// </summary>
    public static FlowMutation ToMutation(FlowMachine machine, FlowChanges changes, long expectedStateVersion, IReadOnlyList<QueuedTask> tasks)
    {
        ArgumentNullException.ThrowIfNull(machine);
        ArgumentNullException.ThrowIfNull(changes);
        ArgumentNullException.ThrowIfNull(tasks);
        var info = machine.Info;
        ThrowIfSpeculative(info);

        Blob? inbox = null;
        if (changes.InboxAppend.Count > 0)
        {
            var entry = new InboxEntry();
            entry.Events.AddRange(changes.InboxAppend);
            inbox = Encode(entry);
        }

        return new FlowMutation(
            RefOf(info),
            expectedStateVersion,
            RunStatus(machine),
            info.Status,
            machine.NextEventId,
            info.LastWriteVersion,
            Encode(info),
            changes.UpsertSteps.ToDictionary(id => id, id => EncodeStep(machine.Steps[id])),
            changes.DeleteSteps,
            changes.UpsertAlarms.ToDictionary(id => id, id => Encode(machine.Alarms[id]), StringComparer.Ordinal),
            changes.DeleteAlarms,
            changes.UpsertLinks.ToDictionary(id => id, id => Encode(machine.Links[id])),
            changes.DeleteLinks,
            inbox,
            changes.ClearInbox,
            tasks)
        {
            UpsertStepInputs = EncodeInputs(machine, changes.UpsertStepInputs),
        };
    }

    private static IReadOnlyDictionary<long, Blob> EncodeInputs(FlowMachine machine, IEnumerable<long> ids)
    {
        Dictionary<long, Blob>? inputs = null;
        foreach (long id in ids)
        {
            if (machine.Steps[id].Scheduled is { } scheduled)
            {
                (inputs ??= [])[id] = Encode(scheduled);
            }
        }
        return inputs ?? (IReadOnlyDictionary<long, Blob>)System.Collections.ObjectModel.ReadOnlyDictionary<long, Blob>.Empty;
    }

    /// <summary>Step kaydı, zamanlama öznitelikleri (input) olmadan: onlar ayrı parçada (<see cref="FlowSnapshot.StepInputs"/>).</summary>
    private static Blob EncodeStep(StepInfo step)
    {
        var scheduled = step.Scheduled;
        if (scheduled is null)
        {
            return Encode(step);
        }
        step.Scheduled = null; // kopyalamadan: makine tek yazarlıdır
        try
        {
            return Encode(step);
        }
        finally
        {
            step.Scheduled = scheduled;
        }
    }

    private static StepInfo DecodeStep(long id, Blob blob, IReadOnlyDictionary<long, Blob> inputs)
    {
        var step = Decode(blob, StepInfo.Parser);
        if (inputs.TryGetValue(id, out var input))
        {
            step.Scheduled = Decode(input, ActivityTaskScheduledEventAttributes.Parser);
        }
        return step;
    }

    /// <summary>Okunan kayıttan makineyi kurar.</summary>
    public static FlowMachine Load(FlowRecord record, FlowMachineLimits? limits = null)
    {
        ArgumentNullException.ThrowIfNull(record);
        var s = record.Snapshot;
        var info = Decode(s.Info, FlowInfo.Parser);
        var inbox = record.Inbox.SelectMany(b => Decode(b, InboxEntry.Parser).Events);
        return FlowMachine.Load(
            info,
            s.NextEntryId,
            s.Steps.Select(kv => DecodeStep(kv.Key, kv.Value, s.StepInputs)),
            s.Alarms.Values.Select(b => Decode(b, AlarmInfo.Parser)),
            inbox,
            limits,
            s.Links.Values.Select(b => Decode(b, LinkInfo.Parser)),
            s.StepInputs.Count == 0 ? static _ => false : s.StepInputs.ContainsKey);
    }

    private static FlowRunStatus RunStatus(FlowMachine machine) =>
        machine.Info.Status == (int)WorkflowExecutionStatus.Running ? FlowRunStatus.Running : FlowRunStatus.Closed;
}
