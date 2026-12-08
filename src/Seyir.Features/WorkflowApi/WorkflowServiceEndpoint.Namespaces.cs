using System.Buffers.Binary;
using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
using Grpc.Core;
using Seyir.Core;
using Seyir.Core.Ports;
using Seyir.Core.Realms;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.ErrorDetails.V1;
using Temporalio.Api.Namespace.V1;
using Temporalio.Api.WorkflowService.V1;

namespace Seyir.Features.WorkflowApi;

/// <summary>
/// Namespace RPC'leri (Temporal: namespace handler, yerel namespace'ler; çoğaltma ve arşivleme yok). Kayıtlar paylaşılan
/// depodadır, istek iletilmez; kaydı yapan düğüm hemen, öbürleri bilinmeyen adı ilk görüşte tabloyu yeniden okuyarak
/// görür. İş istekleri namespace'i <see cref="RealmAsync"/> ile çözer: kayıtsız namespace NamespaceNotFound alır.
/// </summary>
public sealed partial class WorkflowServiceEndpoint
{
    private const int DefaultNamespacePageSize = 100;

    /// <summary>
    /// İsteğin namespace'i (boşsa "default"). Kayıtsız ya da silinmişse NamespaceNotFound; Deprecated namespace'te yeni
    /// iş başlatılamaz (Temporal: Start ve SignalWithStart yalnızca Registered'da).
    /// </summary>
    private async ValueTask<RealmId> RealmAsync(string ns, ServerCallContext context, bool startsWork = false)
    {
        try
        {
            return (await node.Namespaces.ResolveAsync(NamespaceOf(ns), startsWork, context.CancellationToken, mustExist: peers.IsForwarded(context))).Id;
        }
        catch (Exception ex) when (NamespaceErrors.ToRpc(ex) is { } rpc)
        {
            throw rpc;
        }
    }

    public override async Task<RegisterNamespaceResponse> RegisterNamespace(RegisterNamespaceRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        Require(!request.IsGlobalNamespace, "Cannot register global namespace when not enabled");
        // Temporal: saklama süresi zorunlu (validateRetentionDuration; CLI kendi varsayılanını gönderir).
        Require(request.WorkflowExecutionRetentionPeriod is not null, "A valid retention period is not set on request.");
        try
        {
            await node.Namespaces.RegisterAsync(request.Namespace, request.Description, request.OwnerEmail,
                request.WorkflowExecutionRetentionPeriod?.ToTimeSpan(), request.Data, context.CancellationToken);
        }
        catch (Exception ex) when (NamespaceErrors.ToRpc(ex) is { } rpc)
        {
            throw rpc;
        }
        return new RegisterNamespaceResponse();
    }

    public override async Task<DescribeNamespaceResponse> DescribeNamespace(DescribeNamespaceRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        Require(string.IsNullOrEmpty(request.Namespace) || string.IsNullOrEmpty(request.Id),
            "GetNamespace operation failed.  Both ID and Name specified in request.");
        Require(!string.IsNullOrEmpty(request.Namespace) || !string.IsNullOrEmpty(request.Id),
            "GetNamespace operation failed.  Both ID and Name are empty.");
        NamespaceRecord? record;
        if (!string.IsNullOrEmpty(request.Id))
        {
            record = Guid.TryParse(request.Id, System.Globalization.CultureInfo.InvariantCulture, out var id)
                ? await node.Namespaces.FindAsync(new RealmId(id), context.CancellationToken)
                : null;
            if (record is null)
            {
                throw NamespaceErrors.NotFound(request.Id);
            }
        }
        else
        {
            string name = NamespaceOf(request.Namespace);
            try
            {
                // Kayıt zorunlu olmadan önce kullanılmış bir namespace ilk sorulduğunda kaydedilir.
                record = await node.Namespaces.FindAsync(name, context.CancellationToken)
                    ?? await node.Namespaces.ResolveAsync(name, startsWork: false, context.CancellationToken);
            }
            catch (Exception ex) when (NamespaceErrors.ToRpc(ex) is { } rpc)
            {
                throw rpc;
            }
        }
        return await DescribeAsync(record, context.CancellationToken);
    }

    public override async Task<ListNamespacesResponse> ListNamespaces(ListNamespacesRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        int pageSize = request.PageSize <= 0 ? DefaultNamespacePageSize : Math.Min(request.PageSize, 1000);
        int offset = request.NextPageToken.Length == 4 ? BinaryPrimitives.ReadInt32BigEndian(request.NextPageToken.Span) : 0;
        Require(offset >= 0 && (request.NextPageToken.IsEmpty || request.NextPageToken.Length == 4), "Invalid NextPageToken.");
        bool includeDeleted = request.NamespaceFilter?.IncludeDeleted == true;
        var all = (await node.Namespaces.ListAsync(context.CancellationToken))
            .Where(r => includeDeleted || r.State != NamespaceState.Deleted)
            .ToList();
        var response = new ListNamespacesResponse();
        foreach (var record in all.Skip(offset).Take(pageSize))
        {
            response.Namespaces.Add(await DescribeAsync(record, context.CancellationToken));
        }
        if (offset + pageSize < all.Count)
        {
            var token = new byte[4];
            BinaryPrimitives.WriteInt32BigEndian(token, offset + pageSize);
            response.NextPageToken = ByteString.CopyFrom(token);
        }
        return response;
    }

    public override async Task<UpdateNamespaceResponse> UpdateNamespace(UpdateNamespaceRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        // Değiştiren çağrılarda namespace açıkça verilmeli (Temporal: errNamespaceNotSet); boş istek varsayılanı değiştirmesin.
        Require(!string.IsNullOrEmpty(request.Namespace), "Namespace not set on request.");
        Require(!request.PromoteNamespace, "Cannot promote a local namespace: global namespaces are not supported.");
        Require(request.Config is not { CustomSearchAttributeAliases.Count: > 0 },
            "Custom search attribute aliases are managed with OperatorService.AddSearchAttributes.");
        var info = request.UpdateInfo;
        var retention = request.Config?.WorkflowExecutionRetentionTtl;
        NamespaceRecord updated;
        try
        {
            TimeSpan? period = retention is null ? null : NamespaceRegistry.ValidateRetention(retention.ToTimeSpan());
            updated = await node.Namespaces.UpdateAsync(NamespaceOf(request.Namespace), current =>
            {
                if (info is not null)
                {
                    NamespaceRegistry.ValidateStateChange(current.State, info.State);
                }
                var data = new Dictionary<string, string>(current.Data, StringComparer.Ordinal);
                if (info is not null)
                {
                    foreach (var (key, value) in info.Data)
                    {
                        data[key] = value; // Temporal: veri birleştirilir
                    }
                }
                return current with
                {
                    // Temporal: boş açıklama ve e-posta değiştirmez.
                    Description = info is { Description.Length: > 0 } ? info.Description : current.Description,
                    OwnerEmail = info is { OwnerEmail.Length: > 0 } ? info.OwnerEmail : current.OwnerEmail,
                    Data = data,
                    State = info is null || info.State == NamespaceState.Unspecified ? current.State : info.State,
                    Retention = period ?? current.Retention,
                };
            }, context.CancellationToken);
        }
        catch (Exception ex) when (NamespaceErrors.ToRpc(ex) is { } rpc)
        {
            throw rpc;
        }
        var described = await DescribeAsync(updated, context.CancellationToken);
        return new UpdateNamespaceResponse { NamespaceInfo = described.NamespaceInfo, Config = described.Config };
    }

    /// <summary>Temporal: DeprecateNamespace (kullanımdan kalkıyor); durum Deprecated olur, yeni iş başlatılamaz.</summary>
    public override async Task<DeprecateNamespaceResponse> DeprecateNamespace(DeprecateNamespaceRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        Require(!string.IsNullOrEmpty(request.Namespace), "Namespace not set on request.");
        try
        {
            await node.Namespaces.UpdateAsync(NamespaceOf(request.Namespace), current =>
            {
                NamespaceRegistry.ValidateStateChange(current.State, NamespaceState.Deprecated);
                return current with { State = NamespaceState.Deprecated };
            }, context.CancellationToken);
        }
        catch (Exception ex) when (NamespaceErrors.ToRpc(ex) is { } rpc)
        {
            throw rpc;
        }
        return new DeprecateNamespaceResponse();
    }

    private async ValueTask<DescribeNamespaceResponse> DescribeAsync(NamespaceRecord record, CancellationToken ct)
    {
        var info = new NamespaceInfo
        {
            Name = record.Name,
            Id = record.Id.Value.ToString(),
            State = record.State,
            Description = record.Description,
            OwnerEmail = record.OwnerEmail,
            // Seyir'in desteklediği ad alanı yetenekleri (SDK'lar buna göre özellik açar: eager başlatma, update aşamaları).
            Capabilities = new NamespaceInfo.Types.Capabilities { SyncUpdate = true, AsyncUpdate = true, EagerWorkflowStart = true, WorkerHeartbeats = true,
                StandaloneActivities = true, StandaloneActivityStartDelay = true, StandaloneActivityOperatorCommands = true,
                // Poll yanıtları poller ölçekleme önerisi taşır (Lane: PollerScalingDecision); poller ölçeklemesi açık SDK
                // boş poll'da poller azaltabilir. Otomatik katılımda poller ayarı verilmemiş worker'lar ölçeklemeye geçer.
                PollerAutoscaling = node.Options.Lanes.PollerScaling,
                PollerAutoscalingAutoEnroll = node.Options.Lanes.PollerScaling && node.Options.PollerAutoscalingAutoEnroll },
            SupportsSchedules = true,
        };
        foreach (var (key, value) in record.Data)
        {
            info.Data[key] = value;
        }
        var config = new NamespaceConfig { WorkflowExecutionRetentionTtl = Duration.FromTimeSpan(record.Retention) };
        if (record.State != NamespaceState.Deleted)
        {
            // Temporal SQL: ayrılmış sütun → takma ad.
            foreach (var alias in (await node.SearchAttributes.GetAsync(record.Id, ct)).Aliases)
            {
                config.CustomSearchAttributeAliases[alias.Column] = alias.Name;
            }
        }
        return new DescribeNamespaceResponse { NamespaceInfo = info, Config = config };
    }
}

/// <summary>Namespace hatalarının Temporal'ın zengin gRPC hatalarına çevirisi (ayrıntıda ilgili failure mesajı).</summary>
internal static class NamespaceErrors
{
    public static RpcException? ToRpc(Exception ex) => ex switch
    {
        NamespaceNotFoundException nf => NotFound(nf.Namespace),
        NamespaceAlreadyExistsException ae => Rich(StatusCode.AlreadyExists, ae.Message, new NamespaceAlreadyExistsFailure()),
        NamespaceInvalidStateException invalid => InvalidState(invalid),
        NamespaceRequestException request => new RpcException(new Status(StatusCode.InvalidArgument, request.Message)),
        NamespaceConflictException conflict => new RpcException(new Status(StatusCode.Unavailable, conflict.Message)),
        NamespaceRegistryUnavailableException registry => new RpcException(new Status(StatusCode.Unavailable, registry.Message)),
        NamespaceRecentlyDeletedException recent => new RpcException(new Status(StatusCode.Unavailable, recent.Message)),
        NamespaceProtectedException protectedNs => new RpcException(new Status(StatusCode.FailedPrecondition, protectedNs.Message)),
        _ => null,
    };

    public static RpcException NotFound(string name) =>
        Rich(StatusCode.NotFound, $"Namespace {name} is not found.", new NamespaceNotFoundFailure { Namespace = name });

    private static RpcException InvalidState(NamespaceInvalidStateException ex)
    {
        var failure = new NamespaceInvalidStateFailure { Namespace = ex.Namespace, State = ex.State };
        failure.AllowedStates.Add(ex.Allowed);
        return Rich(StatusCode.FailedPrecondition, ex.Message, failure);
    }

    private static RpcException Rich(StatusCode code, string message, IMessage failure)
    {
        var details = new Seyir.Protocol.Rpc.Status { Code = (int)code, Message = message };
        details.Details.Add(Any.Pack(failure));
        return new RpcException(new Status(code, message), new Metadata { { "grpc-status-details-bin", details.ToByteArray() } });
    }
}
