using Google.Protobuf.WellKnownTypes;
using Grpc.Core;
using Seyir.Core.Flows;
using Seyir.Core.Schedules;
using Seyir.Features.Node;
using Seyir.Features.WorkflowApi;
using Seyir.Protocol.Admin;
using Temporalio.Api.Schedule.V1;

namespace Seyir.Features.Diagnostics;

/// <summary>
/// Kaydedilmemiş bir schedule takviminin sonraki anları (yönetim servisinin <c>PreviewSchedule</c>'ı; arayüzün formdaki
/// önizlemesi). Temporal'ın <c>ListScheduleMatchingTimes</c>'ı yalnızca kayıtlı schedule'ı hesaplar. Spec, schedule
/// oluşturulurken olduğu gibi normalleştirilir ve aynı jitter tohumuyla (namespace kimliği + schedule ID) hesaplanır:
/// kaydedilince aynı anlar çıkar. Yalnızca okur; namespace kaydetmez.
/// </summary>
public sealed class SchedulePreview(SeyirNode node, TimeProvider? time = null)
{
    /// <summary>Bir çağrıda en çok an.</summary>
    public const int MaxCount = 100;

    public const int DefaultCount = 10;

    private readonly TimeProvider _time = time ?? TimeProvider.System;

    public async Task<PreviewScheduleResponse> PreviewAsync(PreviewScheduleRequest request, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(request);
        int count = request.Count switch
        {
            0 => DefaultCount,
            < 0 or > MaxCount => throw new RpcException(new Status(StatusCode.InvalidArgument, $"Count must be between 1 and {MaxCount}.")),
            _ => request.Count,
        };
        string name = string.IsNullOrEmpty(request.Namespace) ? "default" : request.Namespace;
        Core.RealmId realm;
        try
        {
            realm = (await node.Namespaces.FindAsync(name, ct)
                ?? throw new RpcException(new Status(StatusCode.NotFound, $"Namespace {name} is not found."))).Id;
        }
        catch (Exception ex) when (ex is not RpcException && NamespaceErrors.ToRpc(ex) is { } rpc)
        {
            throw rpc;
        }

        CompiledScheduleSpec compiled;
        try
        {
            // Normalleştirme eylemi de doğrular: önizlemede eylem yok, yer tutucu verilir (yalnızca takvim hesaplanır).
            var placeholder = new Schedule
            {
                Spec = request.Spec ?? new ScheduleSpec(),
                Action = new ScheduleAction
                {
                    StartWorkflow = new Temporalio.Api.Workflow.V1.NewWorkflowExecutionInfo
                    {
                        WorkflowId = "preview",
                        WorkflowType = new Temporalio.Api.Common.V1.WorkflowType { Name = "preview" },
                        TaskQueue = new Temporalio.Api.TaskQueue.V1.TaskQueue { Name = "preview" },
                    },
                },
            };
            var normalized = FlowMachine.NormalizeSchedule(placeholder, node.Options.Engine.MachineLimits);
            compiled = CompiledScheduleSpec.Compile(normalized.Spec);
        }
        catch (ScheduleSpecException ex)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, ex.Message));
        }

        string seed = FlowMachine.JitterSeedOf(realm.ToString(), FlowMachine.ScheduleFlowId(request.ScheduleId ?? ""));
        var response = new PreviewScheduleResponse { Canonical = compiled.Canonical };
        var t = request.StartTime?.ToDateTimeOffset() ?? _time.GetUtcNow();
        try
        {
            // FlowMachine.ScheduleTimes ile aynı yürüyüş: sonraki an, jitter'lı andan sonra aranır.
            while (response.Times.Count < count && compiled.GetNextTime(seed, t) is { } next)
            {
                response.Times.Add(Timestamp.FromDateTimeOffset(next.Next));
                t = next.Next;
            }
        }
        catch (ScheduleSpecException ex)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, ex.Message));
        }
        return response;
    }
}
