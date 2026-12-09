using Google.Protobuf;
using Seyir.Core.Ports;
using Seyir.Core.Visibility;

namespace Seyir.Core.Flows;

/// <summary>
/// Run'ın görünürlük kaydı (Temporal: visibility manager'ın yazdığı kayıt). Geçmiş uzunluğu, boyutu ve süre Temporal
/// gibi yalnızca kapanışta yazılır; çalışan run'da listede sıfır görünür. Search attribute'lar realm'in o anki
/// şemasıyla sütunlara çevrilir.
/// </summary>
public static class CatalogEntries
{
    public static CatalogEntry Of(FlowMachine m, long version, SearchAttributeSchema schema)
    {
        ArgumentNullException.ThrowIfNull(m);
        return Of(m.Info, m.NextEventId, version, schema, m.IsSchedule ? m.CompiledSpec : null);
    }

    /// <param name="spec">Schedule'ın derlenmiş tanımı (makinenin önbelleği); verilmezse derlenir.</param>
    public static CatalogEntry Of(Seyir.Protocol.Persistence.FlowInfo info, long nextEventId, long version, SearchAttributeSchema schema,
        Schedules.CompiledScheduleSpec? spec = null)
    {
        ArgumentNullException.ThrowIfNull(info);
        ArgumentNullException.ThrowIfNull(schema);
        var execution = FlowExecutionInfo.Of(info, nextEventId);
        bool closed = info.CloseTime is not null;
        if (!closed)
        {
            execution.HistoryLength = 0;
            execution.HistorySizeBytes = 0;
            execution.StateTransitionCount = 0;
        }
        var start = info.StartTime.ToDateTimeOffset();
        DateTimeOffset? close = closed ? info.CloseTime!.ToDateTimeOffset() : null;
        // Standalone activity: kendi kimliğiyle ve bölümüyle (workflow listesinde çıkmaz; ListActivityExecutions bölümü sorgular).
        bool activity = info.Kind == FlowMachine.StandaloneActivityKind;
        bool schedule = info.Kind == FlowMachine.ScheduleKind;
        bool batch = info.Kind == FlowMachine.BatchKind;
        var searchAttributes = info.SearchAttributes;
        if (activity || schedule || batch)
        {
            searchAttributes = searchAttributes?.Clone() ?? new Temporalio.Api.Common.V1.SearchAttributes();
            searchAttributes.IndexedFields[VisibilityQueries.NamespaceDivisionName] = new Temporalio.Api.Common.V1.Payload
            {
                Metadata = { ["encoding"] = Google.Protobuf.ByteString.CopyFromUtf8("json/plain") },
                Data = Google.Protobuf.ByteString.CopyFromUtf8("\"" + (activity ? VisibilityQueries.ActivityDivision
                    : schedule ? VisibilityQueries.ScheduleDivision : VisibilityQueries.BatchDivision) + "\""),
            };
            if (schedule)
            {
                // Temporal: schedule sorgularında izin verilen tek ayrılmış attribute.
                searchAttributes.IndexedFields["TemporalSchedulePaused"] = new Temporalio.Api.Common.V1.Payload
                {
                    Metadata = { ["encoding"] = Google.Protobuf.ByteString.CopyFromUtf8("json/plain") },
                    Data = Google.Protobuf.ByteString.CopyFromUtf8(info.Schedule?.Schedule?.State?.Paused == true ? "true" : "false"),
                };
            }
        }
        if (schedule && info.Schedule is { } state)
        {
            // Liste için özet (Temporal: schedule workflow'unun memo'sundaki __temporal_schedule_info).
            execution.Memo = execution.Memo?.Clone() ?? new Temporalio.Api.Common.V1.Memo();
            execution.Memo.Fields[ScheduleInfoMemoKey] = new Temporalio.Api.Common.V1.Payload
            {
                Metadata = { ["encoding"] = Google.Protobuf.ByteString.CopyFromUtf8("binary/protobuf") },
                Data = ScheduleListInfoOf(info, state, spec).ToByteString(),
            };
        }
        if (batch && info.Batch?.Request is { } request)
        {
            // Temporal: batcher workflow'unun memo'ları (işlem türü, neden, sorgu); liste işlem türünü buradan okur.
            execution.Memo = execution.Memo?.Clone() ?? new Temporalio.Api.Common.V1.Memo();
            execution.Memo.Fields[BatchOperationKinds.TypeMemoKey] = JsonString(BatchOperationKinds.Of(request).Name);
            execution.Memo.Fields[BatchOperationKinds.ReasonMemoKey] = JsonString(request.Reason);
            if (request.VisibilityQuery.Length > 0)
            {
                execution.Memo.Fields[BatchOperationKinds.QueryMemoKey] = JsonString(request.VisibilityQuery);
            }
        }
        return new CatalogEntry(
            new RealmId(Guid.ParseExact(info.RealmId, "N")),
            activity ? FlowMachine.ActivityIdOf(info.FlowId) : schedule ? FlowMachine.ScheduleIdOf(info.FlowId)
                : batch ? FlowMachine.BatchJobIdOf(info.FlowId) : info.FlowId,
            Guid.Parse(info.RunId, System.Globalization.CultureInfo.InvariantCulture),
            version,
            info.WorkflowType,
            info.TaskQueue,
            info.Status,
            start,
            (info.ExecutionTime ?? info.StartTime).ToDateTimeOffset(),
            close,
            closed ? execution.HistoryLength : null,
            closed ? execution.HistorySizeBytes : null,
            close is { } c ? (long)Math.Max(0, (c - start).Ticks) * 100 : null,
            string.IsNullOrEmpty(info.ParentFlowId) ? null : info.ParentFlowId,
            string.IsNullOrEmpty(info.ParentFlowId) ? null : info.ParentRunId,
            execution.RootExecution.WorkflowId,
            execution.RootExecution.RunId,
            schema.ToCatalogJson(searchAttributes),
            FlowCodec.Encode(execution))
        {
            StateTransitionCount = closed ? info.StateTransitionCount : null,
        };
    }

    /// <summary>JSON dizesi taşıyan payload (json/plain).</summary>
    private static Temporalio.Api.Common.V1.Payload JsonString(string value) => new()
    {
        Metadata = { ["encoding"] = Google.Protobuf.ByteString.CopyFromUtf8("json/plain") },
        Data = Google.Protobuf.ByteString.CopyFromUtf8("\"" + System.Text.Json.JsonEncodedText.Encode(value).Value + "\""),
    };

    /// <summary>JSON dizesi payload'ının değeri; çözülemezse null.</summary>
    public static string? JsonStringOf(Temporalio.Api.Common.V1.Payload? payload)
    {
        if (payload is null)
        {
            return null;
        }
        try
        {
            var reader = new System.Text.Json.Utf8JsonReader(payload.Data.Span);
            return reader.Read() && reader.TokenType == System.Text.Json.JsonTokenType.String ? reader.GetString() : null;
        }
        catch (System.Text.Json.JsonException)
        {
            return null;
        }
    }

    /// <summary>Schedule kaydının memo anahtarı (liste özeti).</summary>
    public const string ScheduleInfoMemoKey = "__temporal_schedule_info";

    /// <summary>Listedeki tanım (Temporal: saat dilimi verisi çıkarılır, listeler kısaltılır).</summary>
    private static Temporalio.Api.Schedule.V1.ScheduleSpec? ListSpec(Temporalio.Api.Schedule.V1.ScheduleSpec? spec)
    {
        if (spec is null)
        {
            return null;
        }
        var list = spec.Clone();
        list.TimezoneData = Google.Protobuf.ByteString.Empty;
        Truncate(list.StructuredCalendar);
        Truncate(list.Interval);
        Truncate(list.ExcludeStructuredCalendar);
        return list;

        static void Truncate<T>(Google.Protobuf.Collections.RepeatedField<T> items)
        {
            while (items.Count > ListSpecItems)
            {
                items.RemoveAt(items.Count - 1);
            }
        }
    }

    private const int ListSpecItems = 10;

    /// <summary>Liste kaydındaki son/gelecek çalışma sayısı (Temporal: Recent/FutureActionCountForList).</summary>
    private const int ListActionCount = 5;

    private static Temporalio.Api.Schedule.V1.ScheduleListInfo ScheduleListInfoOf(Seyir.Protocol.Persistence.FlowInfo info,
        Seyir.Protocol.Persistence.ScheduleState state, Schedules.CompiledScheduleSpec? compiled)
    {
        var schedule = state.Schedule;
        var list = new Temporalio.Api.Schedule.V1.ScheduleListInfo
        {
            Spec = ListSpec(schedule.Spec),
            WorkflowType = schedule.Action?.StartWorkflow?.WorkflowType,
            Notes = schedule.State?.Notes ?? "",
            Paused = schedule.State?.Paused ?? false,
        };
        // Temporal: listede son 5 çalışma ve 5 gelecek zaman (duraklatılmışken de), kalan çalışmayla sınırlı
        list.RecentActions.Add(state.Info.RecentActions.Skip(Math.Max(0, state.Info.RecentActions.Count - ListActionCount)));
        int future = schedule.State is { LimitedActions: true } ? (int)Math.Min(schedule.State.RemainingActions, ListActionCount) : ListActionCount;
        if (info.CloseTime is null && future > 0)
        {
            try
            {
                var spec = compiled ?? Schedules.CompiledScheduleSpec.Compile(schedule.Spec ?? new Temporalio.Api.Schedule.V1.ScheduleSpec());
                var t = state.LastProcessedTime?.ToDateTimeOffset() ?? info.StartTime.ToDateTimeOffset();
                for (int i = 0; i < future && spec.GetNextTime(FlowMachine.JitterSeedOf(info.RealmId, info.FlowId), t) is { } next; i++)
                {
                    list.FutureActionTimes.Add(Google.Protobuf.WellKnownTypes.Timestamp.FromDateTimeOffset(next.Next));
                    t = next.Next;
                }
            }
            catch (Schedules.ScheduleSpecException)
            {
                // kayıtlı tanım geçerliydi; çözülemezse gelecek zamanlar boş kalır
            }
        }
        return list;
    }
}
