using System.Buffers.Binary;
using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
using Grpc.Core;
using Seyir.Core;
using Seyir.Core.Flows;
using Seyir.Core.Ports;
using Seyir.Core.Visibility;
using Temporalio.Api.Activity.V1;
using Temporalio.Api.Command.V1;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.ErrorDetails.V1;
using Temporalio.Api.Workflow.V1;
using Temporalio.Api.WorkflowService.V1;

namespace Seyir.Features.WorkflowApi;

/// <summary>
/// Standalone activity (Temporal: StartActivityExecution, Describe/Poll/List/Count/RequestCancel/Terminate/Delete
/// ActivityExecution ve operatör komutları). Yürütme turn'süz, tek step'li bir flow'dur (<see cref="FlowMachine.ActivityFlowId"/>
/// alanında); görünürlükte ayrı bir bölümdedir (workflow listesinde çıkmaz).
/// </summary>
public sealed partial class WorkflowServiceEndpoint
{
    public override Task<StartActivityExecutionResponse> StartActivityExecution(StartActivityExecutionRequest request, ServerCallContext context) =>
        RoutedAsync(context, () => StartActivityExecutionLocalAsync(request, context), (client, options) => client.StartActivityExecutionAsync(request, options));

    private async Task<StartActivityExecutionResponse> StartActivityExecutionLocalAsync(StartActivityExecutionRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        Require(!string.IsNullOrEmpty(request.ActivityId), "ActivityId is required.");
        Require(request.CompletionCallbacks.Count == 0, "CompletionCallbacks are not supported by this Seyir server yet.");
        var limits = node.Options.Engine.MachineLimits;
        Require(System.Text.Encoding.UTF8.GetByteCount(request.ActivityId) <= limits.MaxIdBytes, "ActivityId exceeds size limit.");
        var startDelay = request.StartDelay?.ToTimeSpan() ?? TimeSpan.Zero;
        Require(startDelay >= TimeSpan.Zero, "StartDelay must not be negative.");
        if (Priorities.Validate(request.Priority) is { } badPriority)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, $"invalid priorities: {badPriority}")); // Temporal'ın metni
        }
        var activity = new StandaloneActivity(new ScheduleActivityTaskCommandAttributes
        {
            ActivityId = request.ActivityId,
            ActivityType = request.ActivityType,
            TaskQueue = request.TaskQueue is null ? null : new Temporalio.Api.TaskQueue.V1.TaskQueue { Name = request.TaskQueue.Name },
            ScheduleToCloseTimeout = request.ScheduleToCloseTimeout,
            ScheduleToStartTimeout = request.ScheduleToStartTimeout,
            StartToCloseTimeout = request.StartToCloseTimeout,
            HeartbeatTimeout = request.HeartbeatTimeout,
            RetryPolicy = request.RetryPolicy,
            Input = request.Input,
            Header = request.Header,
            Priority = request.Priority,
        }, startDelay);
        if (FlowMachine.ValidateStandaloneActivity(activity, limits) is { } invalid)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, invalid));
        }
        Require((request.UserMetadata?.CalculateSize() ?? 0) <= limits.MaxPayloadBytes, "UserMetadata exceeds size limit.");
        var realm = await RealmAsync(request.Namespace, context, startsWork: true);
        if (request.SearchAttributes is { IndexedFields.Count: > 0 })
        {
            var schema = await node.SearchAttributes.GetAsync(realm, request.SearchAttributes.IndexedFields.Keys, context.CancellationToken,
                force: peers.IsForwarded(context));
            if (schema.Validate(request.SearchAttributes, SearchAttributeLimits.Default) is { } badAttributes)
            {
                throw new RpcException(new Status(StatusCode.InvalidArgument, badAttributes.Message));
            }
        }
        var reuse = request.IdReusePolicy switch
        {
            ActivityIdReusePolicy.AllowDuplicateFailedOnly => WorkflowIdReusePolicy.AllowDuplicateFailedOnly,
            ActivityIdReusePolicy.RejectDuplicate => WorkflowIdReusePolicy.RejectDuplicate,
            _ => WorkflowIdReusePolicy.AllowDuplicate, // Temporal: varsayılan
        };
        var conflict = request.IdConflictPolicy == ActivityIdConflictPolicy.UseExisting ? WorkflowIdConflictPolicy.UseExisting : WorkflowIdConflictPolicy.Fail;

        string flowId = FlowMachine.ActivityFlowId(request.ActivityId);
        var engine = await EngineAsync(realm, flowId, context);
        var start = new FlowStartRequest(realm, flowId, string.IsNullOrEmpty(request.RequestId) ? Guid.CreateVersion7().ToString() : request.RequestId,
            request.ActivityType!.Name, request.TaskQueue!.Name, Input: null, RunTimeout: null, TurnTimeout: TimeSpan.Zero, request.Identity)
        {
            SearchAttributes = request.SearchAttributes is { IndexedFields.Count: > 0 } ? request.SearchAttributes : null,
            ReusePolicy = reuse,
            ConflictPolicy = conflict,
            RealmName = NamespaceOf(request.Namespace),
            UserMetadata = request.UserMetadata,
            Priority = request.Priority,
            Activity = activity,
        };
        var result = await engine.StartAsync(start, context.CancellationToken);
        return result.Status switch
        {
            FlowCallStatus.Ok => new StartActivityExecutionResponse { RunId = result.RunId.ToString(), Started = result.Started },
            FlowCallStatus.AlreadyRunning => throw ActivityAlreadyStarted(request.ActivityId, result, reuse: false),
            FlowCallStatus.ReuseRejected => throw ActivityAlreadyStarted(request.ActivityId, result, reuse: true),
            _ => throw Failure(result.Status),
        };
    }

    private static RpcException ActivityAlreadyStarted(string activityId, FlowCallResult existing, bool reuse)
    {
        string message = reuse
            ? $"Activity execution already finished and its ID cannot be reused by the ActivityIdReusePolicy. ActivityId: {activityId}, RunId: {existing.RunId}."
            : $"Activity execution is already running. ActivityId: {activityId}, RunId: {existing.RunId}.";
        return Detailed(StatusCode.AlreadyExists, message,
            new ActivityExecutionAlreadyStartedFailure { RunId = existing.RunId.ToString(), StartRequestId = existing.StartRequestId ?? "" });
    }

    public override Task<DescribeActivityExecutionResponse> DescribeActivityExecution(DescribeActivityExecutionRequest request, ServerCallContext context) =>
        RoutedAsync(context, () => DescribeActivityExecutionLocalAsync(request, context), (client, options) => client.DescribeActivityExecutionAsync(request, options));

    private async Task<DescribeActivityExecutionResponse> DescribeActivityExecutionLocalAsync(DescribeActivityExecutionRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        var (engine, flow) = await ActivityFlowAsync(request.Namespace, request.ActivityId, request.RunId, context);
        if (!request.LongPollToken.IsEmpty)
        {
            // Uzun bekleme: durum jetondakinden değişene, activity kapanana ya da süre dolana kadar beklenir.
            var deadline = HistoryPollDeadline(context);
            while (true)
            {
                using var watch = engine.WatchChange(flow);
                var token = await engine.ReadAsync(flow, m => m.IsRunning ? ActivityStateToken(m) : null, context.CancellationToken);
                if (token is null || !token.SequenceEqual(request.LongPollToken.ToByteArray()))
                {
                    break;
                }
                var left = deadline - node.Options.Time.GetUtcNow();
                if (left <= TimeSpan.Zero || node.IsDraining) // kapanışta beklemeden döner (istemci başka düğümde sorar)
                {
                    break;
                }
                try
                {
                    await watch.Closed.WaitAsync(left < HistoryRecheck ? left : HistoryRecheck, node.Options.Time, context.CancellationToken);
                }
                catch (TimeoutException)
                {
                }
            }
        }
        return await engine.ReadAsync(flow, m => DescribeActivity(m, request), context.CancellationToken)
            ?? throw ActivityNotFound();
    }

    private static DescribeActivityExecutionResponse? DescribeActivity(FlowMachine m, DescribeActivityExecutionRequest request)
    {
        if (!m.IsStandaloneActivity)
        {
            return null;
        }
        var info = m.Info;
        var step = m.StandaloneStep ?? info.ActivityStep;
        var scheduled = step?.Scheduled;
        var running = m.IsRunning;
        var activity = new ActivityExecutionInfo
        {
            ActivityId = FlowMachine.ActivityIdOf(info.FlowId),
            RunId = info.RunId,
            ActivityType = scheduled?.ActivityType ?? new ActivityType { Name = info.WorkflowType },
            Status = ActivityStatusOf(info.Status, running && step is { Paused: true }),
            RunState = running && step is not null ? FlowDescription.PendingActivity(step).State : PendingActivityState.Unspecified,
            TaskQueue = scheduled?.TaskQueue?.Name ?? info.TaskQueue,
            ScheduleToCloseTimeout = scheduled?.ScheduleToCloseTimeout,
            ScheduleToStartTimeout = scheduled?.ScheduleToStartTimeout,
            StartToCloseTimeout = scheduled?.StartToCloseTimeout,
            HeartbeatTimeout = scheduled?.HeartbeatTimeout,
            RetryPolicy = scheduled?.RetryPolicy,
            HeartbeatDetails = request.IncludeHeartbeatDetails ? step?.HeartbeatDetails : null,
            LastHeartbeatTime = step?.LastHeartbeatTime,
            LastStartedTime = step?.StartedTime,
            Attempt = step?.Attempt ?? 1,
            ScheduleTime = info.StartTime,
            CloseTime = info.CloseTime,
            LastFailure = request.IncludeLastFailure ? step?.LastFailure : null,
            LastWorkerIdentity = step is null ? "" : step.StartedTime is not null ? step.Identity : step.LastWorkerIdentity,
            NextAttemptScheduleTime = running ? step?.RetryAt : null,
            Priority = scheduled?.Priority,
            SearchAttributes = info.SearchAttributes,
            Header = request.IncludeInput ? scheduled?.Header : null,
            UserMetadata = info.UserMetadata,
            CanceledReason = info.ActivityCanceledReason,
            StartDelay = step?.StartDelay,
            ExecutionTime = info.StartTime,
            StateTransitionCount = info.StateTransitionCount,
        };
        if (scheduled?.ScheduleToCloseTimeout is { } toClose && toClose.ToTimeSpan() > TimeSpan.Zero && step is not null)
        {
            activity.ExpirationTime = Timestamp.FromDateTimeOffset(step.ScheduledTime.ToDateTimeOffset() + toClose.ToTimeSpan());
        }
        if (info.CloseTime is { } closed)
        {
            activity.ExecutionDuration = Duration.FromTimeSpan(closed.ToDateTimeOffset() - info.StartTime.ToDateTimeOffset());
        }
        return new DescribeActivityExecutionResponse
        {
            RunId = info.RunId,
            Info = activity,
            Input = request.IncludeInput ? scheduled?.Input : null,
            Outcome = request.IncludeOutcome ? info.ActivityOutcome : null,
            LongPollToken = running ? ByteString.CopyFrom(ActivityStateToken(m)) : ByteString.Empty, // kapandıysa beklenecek değişiklik yok
        };
    }

    /// <summary>Uzun beklemenin durum jetonu: olay sayısı, durum ve step'in değişen alanları.</summary>
    private static byte[] ActivityStateToken(FlowMachine m)
    {
        var step = m.StandaloneStep;
        var token = new byte[24];
        BinaryPrimitives.WriteInt64LittleEndian(token, m.NextEventId);
        BinaryPrimitives.WriteInt32LittleEndian(token.AsSpan(8), m.Info.Status);
        BinaryPrimitives.WriteInt32LittleEndian(token.AsSpan(12), step?.Attempt ?? 0);
        BinaryPrimitives.WriteInt32LittleEndian(token.AsSpan(16), (step?.StartedTime is null ? 0 : 1) | (step is { Paused: true } ? 2 : 0));
        BinaryPrimitives.WriteInt32LittleEndian(token.AsSpan(20), step?.LastHeartbeatTime?.Nanos ?? 0);
        return token;
    }

    private static ActivityExecutionStatus ActivityStatusOf(int status, bool paused) => (WorkflowExecutionStatus)status switch
    {
        WorkflowExecutionStatus.Running => paused ? ActivityExecutionStatus.Paused : ActivityExecutionStatus.Running,
        WorkflowExecutionStatus.Completed => ActivityExecutionStatus.Completed,
        WorkflowExecutionStatus.Failed => ActivityExecutionStatus.Failed,
        WorkflowExecutionStatus.Canceled => ActivityExecutionStatus.Canceled,
        WorkflowExecutionStatus.Terminated => ActivityExecutionStatus.Terminated,
        WorkflowExecutionStatus.TimedOut => ActivityExecutionStatus.TimedOut,
        _ => ActivityExecutionStatus.Unspecified,
    };

    public override Task<PollActivityExecutionResponse> PollActivityExecution(PollActivityExecutionRequest request, ServerCallContext context) =>
        RoutedLongPollAsync(context, () => PollActivityExecutionLocalAsync(request, context), (client, options) => client.PollActivityExecutionAsync(request, options),
            () => new PollActivityExecutionResponse { RunId = request.RunId ?? "" });

    /// <summary>Sonucu bekler (Temporal: kapanana ya da süre dolana kadar; dolarsa sonuçsuz yanıt, SDK yeniden sorar).</summary>
    private async Task<PollActivityExecutionResponse> PollActivityExecutionLocalAsync(PollActivityExecutionRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        var (engine, flow) = await ActivityFlowAsync(request.Namespace, request.ActivityId, request.RunId, context);
        var deadline = HistoryPollDeadline(context);
        while (true)
        {
            using var watch = engine.WatchClose(flow);
            var state = await engine.ReadAsync(flow, m => m.IsStandaloneActivity ? (m.IsRunning, m.Info.ActivityOutcome) : default((bool, ActivityExecutionOutcome?)?),
                context.CancellationToken) ?? throw ActivityNotFound();
            if (!state.Item1)
            {
                return new PollActivityExecutionResponse { RunId = flow.RunId.ToString(), Outcome = state.Item2 };
            }
            var left = deadline - node.Options.Time.GetUtcNow();
            if (left <= TimeSpan.Zero || node.IsDraining) // kapanışta beklemeden döner (istemci başka düğümde sorar)
            {
                return new PollActivityExecutionResponse { RunId = flow.RunId.ToString() };
            }
            try
            {
                await watch.Closed.WaitAsync(left < HistoryRecheck ? left : HistoryRecheck, node.Options.Time, context.CancellationToken);
            }
            catch (TimeoutException)
            {
            }
        }
    }

    public override async Task<ListActivityExecutionsResponse> ListActivityExecutions(ListActivityExecutionsRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        var realm = await RealmAsync(request.Namespace, context);
        var query = await ParseActivityQueryAsync(request.Query, realm, context.CancellationToken);
        if (query.GroupBy is not null)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "invalid query: operation is not supported: 'GROUP BY' clause is only supported by CountActivityExecutions"));
        }
        int pageSize = request.PageSize <= 0 || request.PageSize > MaxVisibilityPageSize ? MaxVisibilityPageSize : request.PageSize;
        var page = await catalog.ListAsync(new CatalogListRequest(realm, pageSize, ReadPageToken(request.NextPageToken), query.Filter),
            context.CancellationToken);
        var response = new ListActivityExecutionsResponse { NextPageToken = WritePageToken(page.Next) };
        foreach (var blob in page.Executions)
        {
            var e = FlowCodec.Decode(blob, WorkflowExecutionInfo.Parser);
            response.Executions.Add(new ActivityExecutionListInfo
            {
                ActivityId = FlowMachine.ActivityIdOf(e.Execution.WorkflowId),
                RunId = e.Execution.RunId,
                ActivityType = new ActivityType { Name = e.Type?.Name ?? "" },
                ScheduleTime = e.StartTime,
                CloseTime = e.CloseTime,
                Status = ActivityStatusOf((int)e.Status, paused: false),
                SearchAttributes = e.SearchAttributes,
                TaskQueue = e.TaskQueue,
                ExecutionDuration = e.ExecutionDuration,
                ExecutionTime = e.ExecutionTime,
                StateTransitionCount = e.StateTransitionCount,
            });
        }
        return response;
    }

    public override async Task<CountActivityExecutionsResponse> CountActivityExecutions(CountActivityExecutionsRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        var realm = await RealmAsync(request.Namespace, context);
        var query = await ParseActivityQueryAsync(request.Query, realm, context.CancellationToken);
        var count = await catalog.CountAsync(new CatalogCountRequest(realm, query.Filter, query.GroupBy), context.CancellationToken);
        var response = new CountActivityExecutionsResponse { Count = count.Count };
        foreach (var group in count.Groups)
        {
            var aggregation = new CountActivityExecutionsResponse.Types.AggregationGroup { Count = group.Count };
            aggregation.GroupValues.Add(GroupPayload(query.GroupBy!, group.Value));
            response.Groups.Add(aggregation);
        }
        return response;
    }

    private async ValueTask<VisibilityQuery> ParseActivityQueryAsync(string query, RealmId realm, CancellationToken ct)
    {
        var schema = await node.SearchAttributes.GetAsync(realm, ct);
        try
        {
            return VisibilityQueries.ParseActivityQuery(query ?? "", schema.Custom, node.Options.Time.GetUtcNow());
        }
        catch (VisibilityQueryException ex)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "invalid query: " + ex.Message));
        }
    }

    public override Task<RequestCancelActivityExecutionResponse> RequestCancelActivityExecution(RequestCancelActivityExecutionRequest request,
        ServerCallContext context) =>
        RoutedAsync(context, () => RequestCancelActivityExecutionLocalAsync(request, context), (client, options) => client.RequestCancelActivityExecutionAsync(request, options));

    private async Task<RequestCancelActivityExecutionResponse> RequestCancelActivityExecutionLocalAsync(RequestCancelActivityExecutionRequest request,
        ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        await UpdateActivityExecutionAsync(request.Namespace, request.ActivityId, request.RunId,
            (m, now) => m.RequestCancelStandalone(request.Reason, request.Identity, now), context);
        return new RequestCancelActivityExecutionResponse();
    }

    public override Task<TerminateActivityExecutionResponse> TerminateActivityExecution(TerminateActivityExecutionRequest request, ServerCallContext context) =>
        RoutedAsync(context, () => TerminateActivityExecutionLocalAsync(request, context), (client, options) => client.TerminateActivityExecutionAsync(request, options));

    private async Task<TerminateActivityExecutionResponse> TerminateActivityExecutionLocalAsync(TerminateActivityExecutionRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        await UpdateActivityExecutionAsync(request.Namespace, request.ActivityId, request.RunId,
            (m, now) => m.Terminate(request.Reason, null, request.Identity, now), context);
        return new TerminateActivityExecutionResponse();
    }

    public override Task<DeleteActivityExecutionResponse> DeleteActivityExecution(DeleteActivityExecutionRequest request, ServerCallContext context) =>
        RoutedAsync(context, () => DeleteActivityExecutionLocalAsync(request, context), (client, options) => client.DeleteActivityExecutionAsync(request, options));

    private async Task<DeleteActivityExecutionResponse> DeleteActivityExecutionLocalAsync(DeleteActivityExecutionRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        Require(!string.IsNullOrEmpty(request.ActivityId), "ActivityId is required.");
        var status = await DeleteFlowAsync(request.Namespace, FlowMachine.ActivityFlowId(request.ActivityId), request.RunId, context);
        return status switch
        {
            FlowCallStatus.Ok => new DeleteActivityExecutionResponse(),
            FlowCallStatus.NotFound or FlowCallStatus.Stale => throw ActivityNotFound(),
            _ => throw Failure(status),
        };
    }

    public override Task<PauseActivityExecutionResponse> PauseActivityExecution(PauseActivityExecutionRequest request, ServerCallContext context) =>
        string.IsNullOrEmpty(request.WorkflowId)
            ? RoutedAsync(context, () => PauseStandaloneAsync(request, context), (client, options) => client.PauseActivityExecutionAsync(request, options))
            : RoutedAsync(context, async () =>
            {
                await PauseActivityLocalAsync(new PauseActivityRequest
                {
                    Namespace = request.Namespace, Execution = new WorkflowExecution { WorkflowId = request.WorkflowId, RunId = request.RunId },
                    Id = request.ActivityId, Identity = request.Identity, Reason = request.Reason, RequestId = request.RequestId,
                }, context);
                return new PauseActivityExecutionResponse();
            }, (client, options) => client.PauseActivityExecutionAsync(request, options));

    private async Task<PauseActivityExecutionResponse> PauseStandaloneAsync(PauseActivityExecutionRequest request, ServerCallContext context)
    {
        await UpdateActivityExecutionAsync(request.Namespace, request.ActivityId, request.RunId,
            (m, now) => m.PauseSteps(new StepSelector(All: true), request.Identity, request.Reason, now), context);
        return new PauseActivityExecutionResponse();
    }

    public override Task<UnpauseActivityExecutionResponse> UnpauseActivityExecution(UnpauseActivityExecutionRequest request, ServerCallContext context)
    {
        var jitter = Jitter(request.Jitter);
        return string.IsNullOrEmpty(request.WorkflowId)
            ? RoutedAsync(context, async () =>
            {
                await UpdateActivityExecutionAsync(request.Namespace, request.ActivityId, request.RunId,
                    (m, now) => m.UnpauseSteps(new StepSelector(All: true), resetAttempts: false, resetHeartbeat: false, jitter, now), context);
                return new UnpauseActivityExecutionResponse();
            }, (client, options) => client.UnpauseActivityExecutionAsync(request, options))
            : RoutedAsync(context, async () =>
            {
                await UnpauseActivityLocalAsync(new UnpauseActivityRequest
                {
                    Namespace = request.Namespace, Execution = new WorkflowExecution { WorkflowId = request.WorkflowId, RunId = request.RunId },
                    Id = request.ActivityId, Identity = request.Identity, Jitter = request.Jitter,
                }, context);
                return new UnpauseActivityExecutionResponse();
            }, (client, options) => client.UnpauseActivityExecutionAsync(request, options));
    }

    public override Task<ResetActivityExecutionResponse> ResetActivityExecution(ResetActivityExecutionRequest request, ServerCallContext context)
    {
        var jitter = Jitter(request.Jitter);
        return string.IsNullOrEmpty(request.WorkflowId)
            ? RoutedAsync(context, async () =>
            {
                await UpdateActivityExecutionAsync(request.Namespace, request.ActivityId, request.RunId,
                    (m, now) => m.ResetSteps(new StepSelector(All: true), request.ResetHeartbeat, request.KeepPaused, jitter, request.RestoreOriginalOptions, now),
                    context);
                return new ResetActivityExecutionResponse();
            }, (client, options) => client.ResetActivityExecutionAsync(request, options))
            : RoutedAsync(context, async () =>
            {
                await ResetActivityLocalAsync(new ResetActivityRequest
                {
                    Namespace = request.Namespace, Execution = new WorkflowExecution { WorkflowId = request.WorkflowId, RunId = request.RunId },
                    Id = request.ActivityId, Identity = request.Identity, ResetHeartbeat = request.ResetHeartbeat, KeepPaused = request.KeepPaused,
                    Jitter = request.Jitter, RestoreOriginalOptions = request.RestoreOriginalOptions,
                }, context);
                return new ResetActivityExecutionResponse();
            }, (client, options) => client.ResetActivityExecutionAsync(request, options));
    }

    public override Task<UpdateActivityExecutionOptionsResponse> UpdateActivityExecutionOptions(UpdateActivityExecutionOptionsRequest request,
        ServerCallContext context)
    {
        Require(request.RestoreOriginal || request.UpdateMask?.Paths.Count > 0, "UpdateMask is required.");
        RequireValidPriority(request.ActivityOptions?.Priority);
        IReadOnlyList<string> mask = request.UpdateMask?.Paths.ToList() ?? [];
        return string.IsNullOrEmpty(request.WorkflowId)
            ? RoutedAsync(context, async () =>
            {
                ActivityOptions? updated = null;
                await UpdateActivityExecutionAsync(request.Namespace, request.ActivityId, request.RunId,
                    (m, now) => m.UpdateStepOptions(new StepSelector(All: true), request.ActivityOptions, mask, request.RestoreOriginal, now, out updated),
                    context);
                return new UpdateActivityExecutionOptionsResponse { ActivityOptions = updated };
            }, (client, options) => client.UpdateActivityExecutionOptionsAsync(request, options))
            : RoutedAsync(context, async () =>
            {
                var response = await UpdateActivityOptionsLocalAsync(new UpdateActivityOptionsRequest
                {
                    Namespace = request.Namespace, Execution = new WorkflowExecution { WorkflowId = request.WorkflowId, RunId = request.RunId },
                    Id = request.ActivityId, Identity = request.Identity, ActivityOptions = request.ActivityOptions, UpdateMask = request.UpdateMask,
                    RestoreOriginal = request.RestoreOriginal,
                }, context);
                return new UpdateActivityExecutionOptionsResponse { ActivityOptions = response.ActivityOptions };
            }, (client, options) => client.UpdateActivityExecutionOptionsAsync(request, options));
    }

    /// <summary>Standalone activity'nin motoru ve run'ı (run ID yoksa güncel run).</summary>
    private async ValueTask<(FlowEngine Engine, FlowRef Flow)> ActivityFlowAsync(string ns, string activityId, string runId, ServerCallContext context)
    {
        Require(!string.IsNullOrEmpty(activityId), "ActivityId is required.");
        var realm = await RealmAsync(ns, context);
        string flowId = FlowMachine.ActivityFlowId(activityId);
        var engine = await EngineAsync(realm, flowId, context);
        if (!string.IsNullOrEmpty(runId))
        {
            return (engine, new FlowRef(realm, flowId, ParseRunId(runId)));
        }
        var current = await engine.GetCurrentAsync(realm, flowId, context.CancellationToken) ?? throw ActivityNotFound();
        return (engine, new FlowRef(realm, flowId, current.RunId));
    }

    private async ValueTask UpdateActivityExecutionAsync(string ns, string activityId, string runId, Func<FlowMachine, DateTimeOffset, FlowOpResult> op,
        ServerCallContext context)
    {
        var (engine, flow) = await ActivityFlowAsync(ns, activityId, runId, context);
        var result = await engine.UpdateAsync(flow, (m, now) => m.IsStandaloneActivity ? op(m, now) : FlowOpResult.Stale, context.CancellationToken);
        switch (result.Status)
        {
            case FlowCallStatus.Ok:
                return;
            case FlowCallStatus.Closed:
                throw new RpcException(new Status(StatusCode.NotFound, "activity execution already completed"));
            case FlowCallStatus.Stale or FlowCallStatus.NotFound:
                throw ActivityNotFound();
            case FlowCallStatus.Invalid:
                throw new RpcException(new Status(StatusCode.InvalidArgument, "Invalid activity options, or reason or identity exceeds size limit."));
            default:
                throw Failure(result.Status);
        }
    }

    private static RpcException ActivityNotFound() => new(new Status(StatusCode.NotFound, "activity execution not found"));
}
