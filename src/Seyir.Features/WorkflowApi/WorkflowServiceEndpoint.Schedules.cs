using System.Buffers.Binary;
using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
using Grpc.Core;
using Seyir.Core;
using Seyir.Core.Flows;
using Seyir.Core.Ports;
using Seyir.Core.Schedules;
using Seyir.Core.Visibility;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.ErrorDetails.V1;
using Temporalio.Api.Schedule.V1;
using Temporalio.Api.Workflow.V1;
using Temporalio.Api.WorkflowService.V1;

namespace Seyir.Features.WorkflowApi;

/// <summary>
/// Schedule'lar (Temporal: Create/Describe/Update/Patch/Delete/List/CountSchedule, ListScheduleMatchingTimes). Schedule
/// turn'süz bir flow'dur (<see cref="FlowMachine.ScheduleFlowId"/> alanında); görünürlükte TemporalScheduler bölümündedir.
/// </summary>
public sealed partial class WorkflowServiceEndpoint
{
    /// <summary>Schedule flow'unun kayıttaki tipi ve kuyruğu (Temporal'ın scheduler workflow'u gibi; iş dağıtılmaz).</summary>
    private const string SchedulerWorkflowType = "temporal-sys-scheduler-workflow";

    private const string SchedulerTaskQueue = "temporal-sys-scheduler";

    /// <summary>ListScheduleMatchingTimes'ın en çok döndüreceği zaman (Temporal: 1000).</summary>
    private const int MaxMatchingTimes = 1000;

    public override Task<CreateScheduleResponse> CreateSchedule(CreateScheduleRequest request, ServerCallContext context) =>
        RoutedAsync(context, () => CreateScheduleLocalAsync(request, context), (client, options) => client.CreateScheduleAsync(request, options));

    private async Task<CreateScheduleResponse> CreateScheduleLocalAsync(CreateScheduleRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        Require(!string.IsNullOrEmpty(request.ScheduleId), "ScheduleId is required.");
        var limits = node.Options.Engine.MachineLimits;
        Require(System.Text.Encoding.UTF8.GetByteCount(request.ScheduleId) <= limits.MaxIdBytes, "ScheduleId exceeds size limit.");
        Require(!string.IsNullOrEmpty(request.RequestId), "RequestId is not set on request.");
        Require(request.Schedule is not null, "Schedule is required.");
        var schedule = Normalize(request.Schedule!);
        ValidatePatch(request.InitialPatch);
        var memo = ScheduleMemo(request.Memo);
        var realm = await RealmAsync(request.Namespace, context, startsWork: true);
        var attributes = await TypedScheduleAttributesAsync(realm, request.SearchAttributes, context);
        await TypeActionAttributesAsync(realm, schedule, context);
        string flowId = FlowMachine.ScheduleFlowId(request.ScheduleId);
        var engine = await EngineAsync(realm, flowId, context);
        var start = new FlowStartRequest(realm, flowId, request.RequestId,
            SchedulerWorkflowType, SchedulerTaskQueue, Input: null, RunTimeout: null, TurnTimeout: TimeSpan.Zero, request.Identity)
        {
            Memo = memo is { Fields.Count: > 0 } ? memo : null,
            SearchAttributes = attributes,
            ReusePolicy = WorkflowIdReusePolicy.AllowDuplicate, // silinmiş schedule'ın kimliği yeniden kullanılabilir
            ConflictPolicy = WorkflowIdConflictPolicy.Fail,
            RealmName = NamespaceOf(request.Namespace),
            Schedule = new ScheduleStart(request.ScheduleId, schedule, request.InitialPatch),
        };
        var result = await engine.StartAsync(start, context.CancellationToken);
        if (result.Status == FlowCallStatus.Ok && !result.Started)
        {
            // Aynı istek kimliğiyle yinelenen oluşturma (yanıt kaybolmuş olabilir): başarı, güncel belirteçle.
            long token = await engine.ReadAsync(new FlowRef(realm, flowId, result.RunId), m => m.IsSchedule ? m.Info.Schedule.ConflictToken : 1,
                context.CancellationToken);
            return new CreateScheduleResponse { ConflictToken = Token(token) };
        }
        return result.Status switch
        {
            FlowCallStatus.Ok => new CreateScheduleResponse { ConflictToken = Token(1) },
            FlowCallStatus.AlreadyRunning or FlowCallStatus.ReuseRejected => throw Detailed(StatusCode.AlreadyExists,
                $"schedule \"{request.ScheduleId}\" is already registered",
                new WorkflowExecutionAlreadyStartedFailure { RunId = result.RunId.ToString(), StartRequestId = result.StartRequestId ?? "" }),
            _ => throw Failure(result.Status),
        };
    }

    /// <summary>Yamanın notları, örtüşme politikaları ve zamanları (Temporal: Invalid schedule: ...).</summary>
    private static void ValidatePatch(SchedulePatch? patch)
    {
        if (patch is null)
        {
            return;
        }
        Require(patch.Pause.Length <= FlowMachine.ScheduleNotesLimit && patch.Unpause.Length <= FlowMachine.ScheduleNotesLimit,
            "Schedule notes exceeds limit.");
        if (patch.TriggerImmediately is { } trigger)
        {
            RequirePolicy(trigger.OverlapPolicy, "trigger immediately request");
            RequireTimestamp(trigger.ScheduledTime, "trigger immediately request scheduled time");
        }
        for (int i = 0; i < patch.BackfillRequest.Count; i++)
        {
            var backfill = patch.BackfillRequest[i];
            RequirePolicy(backfill.OverlapPolicy, $"backfill request {i}");
            RequireTimestamp(backfill.StartTime, $"backfill request {i} start time");
            RequireTimestamp(backfill.EndTime, $"backfill request {i} end time");
        }
    }

    private static void RequirePolicy(ScheduleOverlapPolicy policy, string field) =>
        Require(System.Enum.IsDefined(policy), $"Invalid schedule: {field} has unsupported overlap policy {(int)policy}");

    /// <summary>Temporal: timestamppb CheckValid (0001-01-01 ile 9999-12-31 arası, nanos 0..999999999).</summary>
    private static void RequireTimestamp(Timestamp? value, string field) =>
        Require(value is null || (value.Seconds is >= -62135596800 and <= 253402300799 && value.Nanos is >= 0 and <= 999_999_999),
            $"Invalid schedule: {field} is not a valid timestamp");

    /// <summary>
    /// Schedule memo'su (Temporal: ReplaceCustomMemo): boş değerler atılır, ayrılmış liste anahtarı ve boyut sınırı
    /// denetlenir; verilmediyse null (güncellemede değişmez), tümü boşsa boş memo (temizlenir).
    /// </summary>
    private Memo? ScheduleMemo(Memo? memo)
    {
        if (memo is null)
        {
            return null;
        }
        Require(!memo.Fields.ContainsKey(CatalogEntries.ScheduleInfoMemoKey), $"Memo key {CatalogEntries.ScheduleInfoMemoKey} is reserved.");
        Require(memo.CalculateSize() <= node.Options.Engine.MachineLimits.MaxPayloadBytes, "Memo exceeds size limit.");
        var filtered = new Memo();
        foreach (var (key, value) in memo.Fields)
        {
            if (value is not null && !SearchAttributeSchema.IsEmptyValue(value))
            {
                filtered.Fields[key] = value;
            }
        }
        return filtered;
    }

    private Schedule Normalize(Schedule schedule)
    {
        try
        {
            return FlowMachine.NormalizeSchedule(schedule, node.Options.Engine.MachineLimits);
        }
        catch (ScheduleSpecException ex)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, ex.Message));
        }
    }

    /// <summary>Attribute'ları doğrular ve tip metadata'sıyla döndürür (Temporal 1.24+); boşsa null.</summary>
    private async ValueTask<SearchAttributes?> TypedScheduleAttributesAsync(RealmId realm, SearchAttributes? attributes, ServerCallContext context)
    {
        if (attributes is not { IndexedFields.Count: > 0 })
        {
            return null;
        }
        var schema = await node.SearchAttributes.GetAsync(realm, attributes.IndexedFields.Keys, context.CancellationToken, force: peers.IsForwarded(context));
        if (schema.Validate(attributes, SearchAttributeLimits.Default) is { } bad)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, bad.Message));
        }
        return schema.WithTypes(attributes);
    }

    /// <summary>Tanımdaki workflow attribute'larını doğrulayıp tiplendirir.</summary>
    private async ValueTask TypeActionAttributesAsync(RealmId realm, Schedule schedule, ServerCallContext context)
    {
        if (schedule.Action?.StartWorkflow is { } start)
        {
            start.SearchAttributes = await TypedScheduleAttributesAsync(realm, start.SearchAttributes, context);
        }
    }

    private static ByteString Token(long token)
    {
        var bytes = new byte[8];
        BinaryPrimitives.WriteInt64BigEndian(bytes, token);
        return ByteString.CopyFrom(bytes);
    }

    public override Task<DescribeScheduleResponse> DescribeSchedule(DescribeScheduleRequest request, ServerCallContext context) =>
        RoutedAsync(context, () => DescribeScheduleLocalAsync(request, context), (client, options) => client.DescribeScheduleAsync(request, options));

    private async Task<DescribeScheduleResponse> DescribeScheduleLocalAsync(DescribeScheduleRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        var (engine, flow) = await ScheduleFlowAsync(request.Namespace, request.ScheduleId, context);
        var now = node.Options.Time.GetUtcNow();
        return await engine.ReadAsync(flow, m => m.IsSchedule && m.IsRunning ? DescribeOf(m, now) : null, context.CancellationToken)
            ?? throw ScheduleNotFound();
    }

    private static DescribeScheduleResponse DescribeOf(FlowMachine m, DateTimeOffset now)
    {
        var data = m.Info.Schedule;
        var info = data.Info.Clone();
        // AllowAll çalışmaları izlenmez (Temporal: DontTrackOverlapping).
        info.RunningWorkflows.Add(data.Running.Where(r => r.Started && r.OverlapPolicy != (int)ScheduleOverlapPolicy.AllowAll)
            .Select(r => r.Execution.Clone()));
        info.FutureActionTimes.Add(m.FutureActionTimes(now).Select(Timestamp.FromDateTimeOffset));
        info.BufferSize = data.Buffered.Count;
        return new DescribeScheduleResponse
        {
            Schedule = data.Schedule.Clone(),
            Info = info,
            Memo = m.Info.Memo ?? new Memo(),
            SearchAttributes = m.Info.SearchAttributes ?? new SearchAttributes(),
            ConflictToken = Token(data.ConflictToken),
        };
    }

    public override Task<UpdateScheduleResponse> UpdateSchedule(UpdateScheduleRequest request, ServerCallContext context) =>
        RoutedAsync(context, () => UpdateScheduleLocalAsync(request, context), (client, options) => client.UpdateScheduleAsync(request, options));

    private async Task<UpdateScheduleResponse> UpdateScheduleLocalAsync(UpdateScheduleRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        Require(request.Schedule is not null, "Schedule is required.");
        var schedule = Normalize(request.Schedule!);
        long? token = request.ConflictToken.Length switch
        {
            0 => null,
            8 => BinaryPrimitives.ReadInt64BigEndian(request.ConflictToken.Span),
            _ => throw new RpcException(new Status(StatusCode.InvalidArgument, "Invalid conflict token.")),
        };
        var (engine, flow) = await ScheduleFlowAsync(request.Namespace, request.ScheduleId, context);
        var memo = ScheduleMemo(request.Memo);
        var attributes = await TypedScheduleAttributesAsync(flow.Realm, request.SearchAttributes, context);
        await TypeActionAttributesAsync(flow.Realm, schedule, context);
        var result = await engine.UpdateAsync(flow, (m, now) =>
            m.UpdateSchedule(schedule, token, memo, request.SearchAttributes is null ? null : attributes ?? new SearchAttributes(), now),
            context.CancellationToken);
        return result.Status switch
        {
            FlowCallStatus.Ok => new UpdateScheduleResponse(),
            FlowCallStatus.Rejected => throw new RpcException(new Status(StatusCode.FailedPrecondition, "mismatched conflict token")),
            _ => throw ScheduleFailure(result.Status),
        };
    }

    public override Task<PatchScheduleResponse> PatchSchedule(PatchScheduleRequest request, ServerCallContext context) =>
        RoutedAsync(context, () => PatchScheduleLocalAsync(request, context), (client, options) => client.PatchScheduleAsync(request, options));

    private async Task<PatchScheduleResponse> PatchScheduleLocalAsync(PatchScheduleRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        Require(request.Patch is not null, "Patch is required.");
        ValidatePatch(request.Patch);
        var (engine, flow) = await ScheduleFlowAsync(request.Namespace, request.ScheduleId, context);
        var result = await engine.UpdateAsync(flow, (m, now) => m.PatchSchedule(request.Patch!, now), context.CancellationToken);
        return result.Status == FlowCallStatus.Ok ? new PatchScheduleResponse() : throw ScheduleFailure(result.Status);
    }

    public override Task<DeleteScheduleResponse> DeleteSchedule(DeleteScheduleRequest request, ServerCallContext context) =>
        RoutedAsync(context, () => DeleteScheduleLocalAsync(request, context), (client, options) => client.DeleteScheduleAsync(request, options));

    /// <summary>Schedule silinir (Temporal: başlattığı workflow'lar çalışmaya devam eder).</summary>
    private async Task<DeleteScheduleResponse> DeleteScheduleLocalAsync(DeleteScheduleRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        Require(!string.IsNullOrEmpty(request.ScheduleId), "ScheduleId is required.");
        var (engine, flow) = await ScheduleFlowAsync(request.Namespace, request.ScheduleId, context);
        bool running = await engine.ReadAsync(flow, m => m.IsSchedule && m.IsRunning, context.CancellationToken);
        if (!running)
        {
            throw ScheduleNotFound();
        }
        var status = await DeleteFlowAsync(request.Namespace, flow.FlowId, flow.RunId.ToString(), context);
        return status switch
        {
            FlowCallStatus.Ok => new DeleteScheduleResponse(),
            FlowCallStatus.NotFound or FlowCallStatus.Stale => throw ScheduleNotFound(),
            _ => throw Failure(status),
        };
    }

    public override Task<ListScheduleMatchingTimesResponse> ListScheduleMatchingTimes(ListScheduleMatchingTimesRequest request, ServerCallContext context) =>
        RoutedAsync(context, () => ListScheduleMatchingTimesLocalAsync(request, context), (client, options) => client.ListScheduleMatchingTimesAsync(request, options));

    private async Task<ListScheduleMatchingTimesResponse> ListScheduleMatchingTimesLocalAsync(ListScheduleMatchingTimesRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        Require(request.StartTime is not null && request.EndTime is not null, "StartTime and EndTime are required.");
        RequireTimestamp(request.StartTime, "start time");
        RequireTimestamp(request.EndTime, "end time");
        var (engine, flow) = await ScheduleFlowAsync(request.Namespace, request.ScheduleId, context);
        var times = await engine.ReadAsync(flow, m => m.IsSchedule && m.IsRunning
            ? m.ScheduleTimes(request.StartTime!.ToDateTimeOffset(), MaxMatchingTimes, request.EndTime!.ToDateTimeOffset())
            : null, context.CancellationToken) ?? throw ScheduleNotFound();
        var response = new ListScheduleMatchingTimesResponse();
        response.StartTime.Add(times.Select(Timestamp.FromDateTimeOffset));
        return response;
    }

    public override async Task<ListSchedulesResponse> ListSchedules(ListSchedulesRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        var realm = await RealmAsync(request.Namespace, context);
        var query = await ParseScheduleQueryAsync(request.Query, realm, context.CancellationToken);
        Require(query.GroupBy is null, "invalid query: 'GROUP BY' clause is only supported by CountSchedules");
        int pageSize = request.MaximumPageSize <= 0 || request.MaximumPageSize > MaxVisibilityPageSize ? MaxVisibilityPageSize : request.MaximumPageSize;
        var page = await catalog.ListAsync(new CatalogListRequest(realm, pageSize, ReadPageToken(request.NextPageToken), query.Filter),
            context.CancellationToken);
        var response = new ListSchedulesResponse { NextPageToken = WritePageToken(page.Next) };
        foreach (var blob in page.Executions)
        {
            var e = FlowCodec.Decode(blob, WorkflowExecutionInfo.Parser);
            var memo = e.Memo?.Clone() ?? new Memo();
            ScheduleListInfo? info = null;
            if (memo.Fields.TryGetValue(CatalogEntries.ScheduleInfoMemoKey, out var payload))
            {
                info = ScheduleListInfo.Parser.ParseFrom(payload.Data);
                memo.Fields.Remove(CatalogEntries.ScheduleInfoMemoKey);
            }
            var attributes = e.SearchAttributes?.Clone() ?? new SearchAttributes();
            attributes.IndexedFields.Remove(VisibilityQueries.NamespaceDivisionName);
            attributes.IndexedFields.Remove("TemporalSchedulePaused"); // Temporal: cleanScheduleSearchAttributes
            response.Schedules.Add(new ScheduleListEntry
            {
                ScheduleId = FlowMachine.ScheduleIdOf(e.Execution.WorkflowId),
                Memo = memo,
                SearchAttributes = attributes,
                Info = info,
            });
        }
        return response;
    }

    public override async Task<CountSchedulesResponse> CountSchedules(CountSchedulesRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        var realm = await RealmAsync(request.Namespace, context);
        var query = await ParseScheduleQueryAsync(request.Query, realm, context.CancellationToken);
        var count = await catalog.CountAsync(new CatalogCountRequest(realm, query.Filter, query.GroupBy), context.CancellationToken);
        var response = new CountSchedulesResponse { Count = count.Count };
        foreach (var group in count.Groups)
        {
            var aggregation = new CountSchedulesResponse.Types.AggregationGroup { Count = group.Count };
            aggregation.GroupValues.Add(GroupPayload(query.GroupBy!, group.Value));
            response.Groups.Add(aggregation);
        }
        return response;
    }

    private async ValueTask<VisibilityQuery> ParseScheduleQueryAsync(string query, RealmId realm, CancellationToken ct)
    {
        var schema = await node.SearchAttributes.GetAsync(realm, ct);
        try
        {
            return VisibilityQueries.ParseScheduleQuery(query ?? "", schema.Custom, node.Options.Time.GetUtcNow());
        }
        catch (VisibilityQueryException ex)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "invalid query: " + ex.Message));
        }
    }

    /// <summary>Schedule'ın motoru ve güncel run'ı.</summary>
    private async ValueTask<(FlowEngine Engine, FlowRef Flow)> ScheduleFlowAsync(string ns, string scheduleId, ServerCallContext context)
    {
        Require(!string.IsNullOrEmpty(scheduleId), "ScheduleId is required.");
        var realm = await RealmAsync(ns, context);
        string flowId = FlowMachine.ScheduleFlowId(scheduleId);
        var engine = await EngineAsync(realm, flowId, context);
        var current = await engine.GetCurrentAsync(realm, flowId, context.CancellationToken) ?? throw ScheduleNotFound();
        return (engine, new FlowRef(realm, flowId, current.RunId));
    }

    private static RpcException ScheduleNotFound() => new(new Status(StatusCode.NotFound, "schedule not found"));

    private static RpcException ScheduleFailure(FlowCallStatus status) => status switch
    {
        FlowCallStatus.Closed or FlowCallStatus.NotFound or FlowCallStatus.Stale => ScheduleNotFound(),
        _ => Failure(status),
    };
}
