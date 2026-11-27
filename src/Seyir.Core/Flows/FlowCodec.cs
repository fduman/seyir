using System.Globalization;
using Google.Protobuf;
using Seyir.Core.Cells;
using Seyir.Core.Ports;
using Seyir.Core.Queues;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.History.V1;

namespace Seyir.Core.Flows;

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
    /// Bir yazının journal txn ID'si: biletin ilk ID'si. Task ID'leriyle aynı epoch bloğundan geldiği için cell içinde
    /// artandır; aynı düğümün sonraki bir yeniden yazısı daha yüksek txn alır ve zincirde onu geçer.
    /// </summary>
    public static long TxnIdOf(WriteTicket ticket) => ticket.Start;

    /// <summary>Bir yazı için gereken ID sayısı: journal txn'i + her task için bir.</summary>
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

    /// <summary>
    /// Bekleyen task'lara biletin txn'den sonraki ID'lerini verir. Dispatch anahtarı (0, id); alarm anahtarı
    /// (ateşleme zamanı, id), ateşleme zamanı en az <see cref="WriteTicket.AlarmFloorTicks"/> (okuyucunun geçtiği bir
    /// zamana yazılan alarm kaybolmasın). Bilet tam olarak <see cref="IdsNeeded"/> kadar ID taşımalı.
    /// </summary>
    public static IReadOnlyList<QueuedTask> AssignKeys(IReadOnlyList<PendingTask> tasks, WriteTicket ticket)
    {
        ArgumentNullException.ThrowIfNull(tasks);
        if (ticket.End - ticket.Start != IdsNeeded(tasks))
        {
            throw new ArgumentException($"Ticket covers {ticket.End - ticket.Start} IDs but {IdsNeeded(tasks)} are needed.", nameof(ticket));
        }
        var queued = new QueuedTask[tasks.Count];
        for (int i = 0; i < tasks.Count; i++)
        {
            var t = tasks[i];
            long fireAt = t.Kind == CellQueueKind.Dispatch ? 0 : Math.Max(t.FireAt.UtcTicks, ticket.AlarmFloorTicks);
            queued[i] = new QueuedTask(t.Kind, new QueueKey(fireAt, ticket.Start + 1 + i), Encode(t.Record));
        }
        return queued;
    }

    public static FlowRef RefOf(FlowInfo info)
    {
        ArgumentNullException.ThrowIfNull(info);
        return new FlowRef(
            new RealmId(Guid.ParseExact(info.RealmId, "N")),
            info.FlowId,
            Guid.Parse(info.RunId, CultureInfo.InvariantCulture));
    }

    /// <summary>Yeni bir run'ın tam kaydı (sürüm 1).</summary>
    public static FlowSnapshot ToSnapshot(FlowMachine machine, IReadOnlyList<QueuedTask> tasks)
    {
        ArgumentNullException.ThrowIfNull(machine);
        ArgumentNullException.ThrowIfNull(tasks);
        var info = machine.Info;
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
            machine.Steps.ToDictionary(kv => kv.Key, kv => Encode(kv.Value)),
            machine.Alarms.ToDictionary(kv => kv.Key, kv => Encode(kv.Value), StringComparer.Ordinal),
            new Dictionary<long, Blob>(),
            tasks);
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
            changes.UpsertSteps.ToDictionary(id => id, id => Encode(machine.Steps[id])),
            changes.DeleteSteps,
            changes.UpsertAlarms.ToDictionary(id => id, id => Encode(machine.Alarms[id]), StringComparer.Ordinal),
            changes.DeleteAlarms,
            new Dictionary<long, Blob>(),
            [],
            inbox,
            changes.ClearInbox,
            tasks);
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
            s.Steps.Values.Select(b => Decode(b, StepInfo.Parser)),
            s.Alarms.Values.Select(b => Decode(b, AlarmInfo.Parser)),
            inbox,
            limits);
    }

    private static FlowRunStatus RunStatus(FlowMachine machine) =>
        machine.Info.Status == (int)WorkflowExecutionStatus.Running ? FlowRunStatus.Running : FlowRunStatus.Closed;
}
