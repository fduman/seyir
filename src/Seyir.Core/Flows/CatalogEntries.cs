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
        return Of(m.Info, m.NextEventId, version, schema);
    }

    /// <summary>Kalıcı kayıttan (backfill taraması; makine yüklenmez).</summary>
    public static CatalogEntry Of(FlowRunSummary run, Func<RealmId, SearchAttributeSchema> schemaOf)
    {
        ArgumentNullException.ThrowIfNull(run);
        ArgumentNullException.ThrowIfNull(schemaOf);
        var info = FlowCodec.Decode(run.Info, Seyir.Protocol.Persistence.FlowInfo.Parser);
        return Of(info, run.NextEntryId, run.StateVersion, schemaOf(new RealmId(Guid.ParseExact(info.RealmId, "N"))));
    }

    public static CatalogEntry Of(Seyir.Protocol.Persistence.FlowInfo info, long nextEventId, long version, SearchAttributeSchema schema)
    {
        ArgumentNullException.ThrowIfNull(info);
        ArgumentNullException.ThrowIfNull(schema);
        var execution = FlowExecutionInfo.Of(info, nextEventId);
        bool closed = info.CloseTime is not null;
        if (!closed)
        {
            execution.HistoryLength = 0;
            execution.HistorySizeBytes = 0;
        }
        var start = info.StartTime.ToDateTimeOffset();
        DateTimeOffset? close = closed ? info.CloseTime!.ToDateTimeOffset() : null;
        return new CatalogEntry(
            new RealmId(Guid.ParseExact(info.RealmId, "N")),
            info.FlowId,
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
            schema.ToCatalogJson(info.SearchAttributes),
            FlowCodec.Encode(execution));
    }
}
