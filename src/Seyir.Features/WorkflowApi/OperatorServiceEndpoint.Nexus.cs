using System.Text;
using System.Text.RegularExpressions;
using Google.Protobuf;
using Grpc.Core;
using Seyir.Core;
using Seyir.Core.Flows;
using Seyir.Core.Nexus;
using Seyir.Core.Ports;
using Seyir.Core.Realms;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Nexus.V1;
using Temporalio.Api.OperatorService.V1;

namespace Seyir.Features.WorkflowApi;

/// <summary>
/// Nexus endpoint yönetimi (Temporal: nexus_endpoint_client.go; sınırlar, hata kodları ve mesajlar onunki). Kayıt küme
/// geneli ve paylaşılan depodadır; istek iletilmez. Değişiklik diğer düğümlere bildirilir
/// (<see cref="Node.SeyirNode.NexusEndpointsChangedAsync"/>).
/// </summary>
public sealed partial class OperatorServiceEndpoint
{
    private const int MaxEndpointNameLength = 200;
    private const int MaxEndpointDescriptionBytes = 20_000;
    private const int MaxEndpointUrlBytes = 4_096;
    private const int MaxTargetTaskQueueBytes = 1_000;
    private const int DefaultEndpointPage = 100;
    private const int MaxEndpointPage = 1_000;

    private const string EndpointNamePattern = @"^[a-zA-Z][a-zA-Z0-9\-]*[a-zA-Z0-9]$";

    // \z: .NET'te $ sondaki satır sonundan önce de eşleşir.
    [GeneratedRegex(@"\A[a-zA-Z][a-zA-Z0-9\-]*[a-zA-Z0-9]\z")]
    private static partial Regex EndpointName();

    private NexusEndpointRegistry Endpoints => node.NexusEndpoints is not { } endpoints
        ? throw new RpcException(new Status(StatusCode.Unimplemented, "Nexus endpoints are not available on this server."))
        : HasEndpointTable ? endpoints
        : throw new RpcException(new Status(StatusCode.FailedPrecondition, "Nexus endpoints are unavailable until every node in the cluster is upgraded."));

    /// <summary>Eski düğümler yüzünden bekleyen bir contract adımı, endpoint tablosunu açan expand adımını da bekletir.</summary>
    private bool HasEndpointTable => format.AppliedVersion >= NexusEndpointRegistry.SchemaVersion;

    public override async Task<CreateNexusEndpointResponse> CreateNexusEndpoint(CreateNexusEndpointRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        var endpoints = Endpoints;
        var data = await ValidateAsync(request.Spec, context.CancellationToken);
        var created = await endpoints.CreateAsync(request.Spec.Name, data, context.CancellationToken)
            ?? throw NameTaken("creating", request.Spec.Name);
        await node.NexusEndpointsChangedAsync();
        return new CreateNexusEndpointResponse { Endpoint = await ToApiAsync(created, context.CancellationToken) };
    }

    public override async Task<UpdateNexusEndpointResponse> UpdateNexusEndpoint(UpdateNexusEndpointRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        var endpoints = Endpoints;
        var data = await ValidateAsync(request.Spec, context.CancellationToken);
        if (!Guid.TryParse(request.Id, out var id))
        {
            throw EndpointNotFound($"error updating Nexus endpoint. endpoint ID {request.Id} not found");
        }
        var (write, updated) = await endpoints.UpdateAsync(id, request.Version, request.Spec.Name, data, context.CancellationToken);
        if (updated is null)
        {
            throw write.Outcome switch
            {
                NexusEndpointWriteOutcome.NotFound => EndpointNotFound($"error updating Nexus endpoint. endpoint ID {request.Id} not found"),
                NexusEndpointWriteOutcome.NameTaken => NameTaken("updating", request.Spec.Name),
                _ => new RpcException(new Status(StatusCode.FailedPrecondition,
                    $"nexus endpoint version mismatch. received: {request.Version} expected {write.CurrentVersion}")),
            };
        }
        await node.NexusEndpointsChangedAsync();
        return new UpdateNexusEndpointResponse { Endpoint = await ToApiAsync(updated, context.CancellationToken) };
    }

    /// <summary>Sürüm verilmiş olmalı ama Temporal gibi karşılaştırılmaz: kimliğin satırı silinir.</summary>
    public override async Task<DeleteNexusEndpointResponse> DeleteNexusEndpoint(DeleteNexusEndpointRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        var endpoints = Endpoints;
        var issues = new List<string>();
        var id = ParseEndpointId(request.Id, issues);
        if (request.Version <= 0)
        {
            issues.Add("endpoint version is non-positive");
        }
        ThrowIf(issues);
        if (!await endpoints.DeleteAsync(id, context.CancellationToken))
        {
            throw EndpointNotFound($"error deleting nexus endpoint with ID: {request.Id}");
        }
        await node.NexusEndpointsChangedAsync();
        return new DeleteNexusEndpointResponse();
    }

    public override async Task<GetNexusEndpointResponse> GetNexusEndpoint(GetNexusEndpointRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        var endpoints = Endpoints;
        var issues = new List<string>();
        var id = ParseEndpointId(request.Id, issues);
        ThrowIf(issues);
        var endpoint = await endpoints.GetAsync(id, context.CancellationToken)
            ?? throw EndpointNotFound($"Nexus endpoint with ID `{request.Id}` not found");
        return new GetNexusEndpointResponse { Endpoint = await ToApiAsync(endpoint, context.CancellationToken) };
    }

    /// <summary>
    /// Kimlik sırasıyla sayfalar; sayfa belirteci son dönen endpoint'in kimliğidir. <c>name</c> verilirse sayfalama yok
    /// sayılır, eşleşen endpoint (en çok bir) döner.
    /// </summary>
    public override async Task<ListNexusEndpointsResponse> ListNexusEndpoints(ListNexusEndpointsRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        var endpoints = Endpoints;
        var response = new ListNexusEndpointsResponse();
        if (!string.IsNullOrEmpty(request.Name))
        {
            if ((await endpoints.ListAsync(context.CancellationToken)).FirstOrDefault(e => e.Name == request.Name) is { } named)
            {
                response.Endpoints.Add(await ToApiAsync(named, context.CancellationToken));
            }
            return response;
        }
        int size = request.PageSize switch
        {
            < 0 => throw Invalid("page_size is negative"),
            0 => DefaultEndpointPage,
            > MaxEndpointPage => throw Invalid($"page_size exceeds limit of {MaxEndpointPage}"),
            _ => request.PageSize,
        };
        Guid? after = request.NextPageToken.Length switch
        {
            0 => null,
            16 => new Guid(request.NextPageToken.Span, bigEndian: true),
            _ => throw Invalid("invalid next_page_token"),
        };
        var rest = (await endpoints.ListAsync(context.CancellationToken)).Where(e => after is not { } last || e.Id.CompareTo(last) > 0).Take(size + 1).ToList();
        foreach (var endpoint in rest.Take(size))
        {
            response.Endpoints.Add(await ToApiAsync(endpoint, context.CancellationToken));
        }
        if (rest.Count > size)
        {
            response.NextPageToken = ByteString.CopyFrom(rest[size - 1].Id.ToByteArray(bigEndian: true));
        }
        return response;
    }

    /// <summary>
    /// Temporal: validateUpsertSpec. Sorunlar toplanıp tek InvalidArgument'ta döner; kayıtsız hedef namespace hemen
    /// FailedPrecondition'dır. Hedef namespace kimliğiyle saklanır.
    /// </summary>
    private async ValueTask<NexusEndpointData> ValidateAsync(EndpointSpec? spec, CancellationToken ct)
    {
        var issues = new List<string>();
        string name = spec?.Name ?? "";
        if (name.Length == 0)
        {
            issues.Add("endpoint name not set");
        }
        else
        {
            if (Encoding.UTF8.GetByteCount(name) > MaxEndpointNameLength)
            {
                issues.Add($"endpoint name exceeds length limit of {MaxEndpointNameLength}");
            }
            if (!EndpointName().IsMatch(name))
            {
                issues.Add($"endpoint name must match the regex: \"{EndpointNamePattern.Replace("\\", "\\\\", StringComparison.Ordinal)}\"");
            }
        }
        var data = new NexusEndpointData();
        switch (spec?.Target?.VariantCase ?? EndpointTarget.VariantOneofCase.None)
        {
            case EndpointTarget.VariantOneofCase.Worker:
                var worker = spec!.Target.Worker;
                data.Worker = new NexusEndpointData.Types.Worker { TaskQueue = worker.TaskQueue };
                if (worker.Namespace.Length == 0)
                {
                    issues.Add("target namespace not set");
                }
                else
                {
                    data.Worker.NamespaceId = (await TargetNamespaceAsync(worker.Namespace, ct)).Id.Value.ToString();
                }
                if (TaskQueueIssue(worker.TaskQueue) is { } issue)
                {
                    issues.Add($"invalid target task queue: \"{issue}\"");
                }
                break;
            case EndpointTarget.VariantOneofCase.External:
                string url = spec!.Target.External.Url;
                data.External = new NexusEndpointData.Types.External { Url = url };
                if (url.Length == 0)
                {
                    issues.Add("empty target URL");
                }
                else if (Encoding.UTF8.GetByteCount(url) > MaxEndpointUrlBytes)
                {
                    issues.Add($"target URL length exceeds limit of {MaxEndpointUrlBytes}");
                }
                else if (!Uri.TryCreate(url, UriKind.Absolute, out var parsed))
                {
                    issues.Add("invalid target URL: the URL is not absolute or cannot be parsed");
                }
                else if (parsed.Scheme != Uri.UriSchemeHttp && parsed.Scheme != Uri.UriSchemeHttps)
                {
                    issues.Add($"invalid target URL scheme: \"{parsed.Scheme}\", expected http or https");
                }
                break;
            default:
                issues.Add("empty target variant");
                ThrowIf(issues);
                break;
        }
        if (spec?.Description is { } description)
        {
            if (description.CalculateSize() > MaxEndpointDescriptionBytes)
            {
                issues.Add($"description size exceeds limit of {MaxEndpointDescriptionBytes}");
            }
            data.Description = description;
        }
        ThrowIf(issues);
        return data;
    }

    private async ValueTask<NamespaceRecord> TargetNamespaceAsync(string ns, CancellationToken ct)
    {
        try
        {
            return await node.Namespaces.ResolveAsync(ns, startsWork: false, ct);
        }
        catch (Exception ex) when (ex is NamespaceNotFoundException or NamespaceInvalidStateException)
        {
            throw new RpcException(new Status(StatusCode.FailedPrecondition, $"could not verify namespace referenced by target exists: {ex.Message}"));
        }
        catch (Exception ex) when (NamespaceErrors.ToRpc(ex) is { } rpc)
        {
            throw rpc;
        }
    }

    /// <summary>Temporal: tqid.Validate.</summary>
    private static string? TaskQueueIssue(string taskQueue) =>
        taskQueue.Length == 0 ? "taskQueue is not set"
        : Encoding.UTF8.GetByteCount(taskQueue) > MaxTargetTaskQueueBytes ? "taskQueue length exceeds limit"
        : taskQueue.StartsWith(FlowMachine.ReservedTaskQueuePrefix, StringComparison.Ordinal)
            ? $"task queue name cannot start with reserved prefix {FlowMachine.ReservedTaskQueuePrefix}"
        : null;

    /// <summary>
    /// Namespace hedefi güncel adıyla döner. Namespace kaydı bulunamazsa kimliği yazılır (Temporal bütün listeyi NotFound
    /// ile reddeder; burada tek bozuk kayıt listeyi gizlemez).
    /// </summary>
    private async ValueTask<Endpoint> ToApiAsync(NexusEndpoint endpoint, CancellationToken ct)
    {
        var target = new EndpointTarget();
        if (endpoint.Data.External is { } external)
        {
            target.External = new EndpointTarget.Types.External { Url = external.Url };
        }
        else if (endpoint.Data.Worker is { } worker)
        {
            var ns = endpoint.TargetRealm is { } realm ? await node.Namespaces.FindAsync(realm, ct) : null;
            target.Worker = new EndpointTarget.Types.Worker { Namespace = ns?.Name ?? worker.NamespaceId, TaskQueue = worker.TaskQueue };
        }
        return new Endpoint
        {
            Id = endpoint.Id.ToString(),
            Version = endpoint.Version,
            Spec = new EndpointSpec { Name = endpoint.Name, Description = endpoint.Data.Description?.Clone(), Target = target },
            CreatedTime = endpoint.Data.CreatedTime?.Clone(),
            LastModifiedTime = endpoint.Data.ModifiedTime?.Clone(),
            UrlPrefix = $"/nexus/endpoints/{endpoint.Id}/services",
        };
    }

    /// <summary>
    /// Temporal varsayılanı: bir Nexus endpoint'inin hedefi olan namespace silinemez. Denetimle silme arasında kaydedilen
    /// endpoint kaçabilir (Temporal'da da öyle); o endpoint'in çağrıları namespace bulunamadı hatası alır.
    /// </summary>
    private async ValueTask RequireNoEndpointTargetsAsync(string? name, RealmId? id, CancellationToken ct)
    {
        if (node.NexusEndpoints is not { } endpoints || !HasEndpointTable) // tablo yoksa endpoint de yok
        {
            return;
        }
        var record = id is { } realm ? await node.Namespaces.FindAsync(realm, ct)
            : string.IsNullOrEmpty(name) ? null : await node.Namespaces.FindAsync(name, ct);
        if (record is null || record.State == Temporalio.Api.Enums.V1.NamespaceState.Deleted)
        {
            return;
        }
        if ((await endpoints.ListAsync(ct)).FirstOrDefault(e => e.TargetRealm == record.Id) is { } endpoint)
        {
            throw new RpcException(new Status(StatusCode.FailedPrecondition,
                $"cannot delete a namespace that is a target of a Nexus endpoint {endpoint.Name}"));
        }
    }

    private static Guid ParseEndpointId(string id, List<string> issues)
    {
        if (id.Length == 0)
        {
            issues.Add("endpoint ID not set");
        }
        else if (!Guid.TryParse(id, out var parsed))
        {
            issues.Add($"malformed endpoint ID: \"{(id.Length == 36 ? "invalid UUID format" : $"invalid UUID length: {id.Length}")}\"");
        }
        else
        {
            return parsed;
        }
        return Guid.Empty;
    }

    private static void ThrowIf(List<string> issues)
    {
        if (issues.Count > 0)
        {
            throw Invalid(string.Join(", ", issues));
        }
    }

    private static RpcException NameTaken(string action, string name) => new(new Status(StatusCode.AlreadyExists,
        $"error {action} Nexus endpoint. Endpoint with name {name} already registered"));

    private static RpcException EndpointNotFound(string message) => new(new Status(StatusCode.NotFound, message));
}
