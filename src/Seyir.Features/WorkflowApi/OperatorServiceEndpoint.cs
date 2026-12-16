using Grpc.Core;
using Seyir.Core;
using Seyir.Core.Ports;
using Seyir.Core.Visibility;
using Seyir.Features.Node;
using Temporalio.Api.OperatorService.V1;

namespace Seyir.Features.WorkflowApi;

/// <summary>
/// Temporal OperatorService'in search attribute RPC'leri (SQL visibility kuralları): özel attribute'lar realm'e kayıtlı
/// takma adlardır, her biri tipinin önceden ayrılmış bir sütununa (ör. <c>Keyword01</c>) eşlenir. Kayıt paylaşılan
/// görünürlük deposundadır; istek iletilmez. Kaydı yapan düğüm hemen, öbürleri en çok
/// <see cref="SearchAttributeRegistry.RefreshInterval"/> sonra görür. Nexus endpoint RPC'leri ayrı dosyadadır. Diğer
/// RPC'ler Unimplemented.
/// </summary>
public sealed partial class OperatorServiceEndpoint(SeyirNode node, ClusterFormat format) : OperatorService.OperatorServiceBase
{
    public override async Task<AddSearchAttributesResponse> AddSearchAttributes(AddSearchAttributesRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        if (request.SearchAttributes.Count == 0)
        {
            throw Invalid("SearchAttributes are not set on request.");
        }
        var attributes = new Dictionary<string, CatalogValueType>(StringComparer.Ordinal);
        foreach (var (name, type) in request.SearchAttributes)
        {
            // Ters tırnak ve kontrol karakterli ad kaydedilip yazılabilir ama sorgu dilinde yazılamaz.
            if (string.IsNullOrWhiteSpace(name) || name.Length > MaxNameLength || name.Any(ch => ch == '`' || char.IsControl(ch)))
            {
                throw Invalid($"Search attribute name '{name}' is not valid: it must be 1 to {MaxNameLength} characters without backticks or control characters.");
            }
            if (SearchAttributeSchema.IsReserved(name))
            {
                throw Invalid($"Search attribute {name} is reserved by system.");
            }
            attributes[name] = IndexedTypes.From(type) ?? throw Invalid($"Unknown search attribute type: {type}.");
        }
        var realm = await RealmAsync(request.Namespace, context);
        await RunAsync(() => node.SearchAttributes.AddAsync(realm, attributes, context.CancellationToken));
        return new AddSearchAttributesResponse();
    }

    public override async Task<RemoveSearchAttributesResponse> RemoveSearchAttributes(RemoveSearchAttributesRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        if (request.SearchAttributes.Count == 0)
        {
            throw Invalid("SearchAttributes are not set on request.");
        }
        var realm = await RealmAsync(request.Namespace, context);
        await RunAsync(() => node.SearchAttributes.RemoveAsync(realm, [.. request.SearchAttributes], context.CancellationToken));
        return new RemoveSearchAttributesResponse();
    }

    public override async Task<ListSearchAttributesResponse> ListSearchAttributes(ListSearchAttributesRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        var schema = await node.SearchAttributes.GetAsync(await RealmAsync(request.Namespace, context), context.CancellationToken);
        var response = new ListSearchAttributesResponse();
        foreach (var alias in schema.Aliases)
        {
            response.CustomAttributes[alias.Name] = IndexedTypes.Of(alias.Type);
        }
        foreach (var (name, type) in SearchAttributeSchema.SystemAttributes())
        {
            response.SystemAttributes[name] = IndexedTypes.Of(type);
        }
        return response;
    }

    /// <summary>
    /// Temporal: DeleteNamespace. Namespace Deleted olur ve <c>&lt;ad&gt;-deleted-&lt;kimlik öneki&gt;</c> adını alır; run'lar,
    /// görünürlük kayıtları ve lane'ler arka planda temizlenir. <c>namespace_delete_delay</c> yok sayılır: silinen
    /// namespace'in satırı kalıcıdır (kimliği bir daha verilmez).
    /// </summary>
    public override async Task<DeleteNamespaceResponse> DeleteNamespace(DeleteNamespaceRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        if (!node.CanPurgeNamespaces)
        {
            throw new RpcException(new Status(StatusCode.FailedPrecondition, "Namespace deletion requires a visibility store."));
        }
        if (!string.IsNullOrEmpty(request.Namespace) && !string.IsNullOrEmpty(request.NamespaceId))
        {
            throw Invalid("only one of namespace or namespace ID must be set");
        }
        RealmId? id = null;
        if (!string.IsNullOrEmpty(request.NamespaceId))
        {
            id = Guid.TryParse(request.NamespaceId, System.Globalization.CultureInfo.InvariantCulture, out var parsed)
                ? new RealmId(parsed)
                : throw Invalid($"namespace {request.NamespaceId} is not found");
        }
        try
        {
            await RequireNoEndpointTargetsAsync(request.Namespace, id, context.CancellationToken);
            var deleted = await node.Namespaces.DeleteAsync(request.Namespace, id, context.CancellationToken);
            node.WakeNamespacePurger();
            return new DeleteNamespaceResponse { DeletedNamespace = deleted.Name };
        }
        catch (Exception ex) when (NamespaceErrors.ToRpc(ex) is { } rpc)
        {
            throw rpc;
        }
    }

    /// <summary>Takma ad uzunluğu sınırı (Temporal SQL'de namespace kaydına yazılır; Seyir'de tabloya).</summary>
    private const int MaxNameLength = 255;

    /// <summary>Temporal SQL: kayıt namespace'e bağlıdır; boş ya da kayıtsız namespace reddedilir.</summary>
    private async ValueTask<RealmId> RealmAsync(string ns, ServerCallContext context)
    {
        if (string.IsNullOrEmpty(ns))
        {
            throw Invalid("Namespace is not set on request.");
        }
        try
        {
            return (await node.Namespaces.ResolveAsync(ns, startsWork: false, context.CancellationToken)).Id;
        }
        catch (Exception ex) when (NamespaceErrors.ToRpc(ex) is { } rpc)
        {
            throw rpc;
        }
    }

    private static RpcException Invalid(string message) => new(new Status(StatusCode.InvalidArgument, message));

    private static async Task RunAsync(Func<ValueTask> action)
    {
        try
        {
            await action();
        }
        catch (SearchAttributeRegistrationException ex)
        {
            throw new RpcException(new Status(ex.Unavailable ? StatusCode.Unavailable : StatusCode.InvalidArgument, ex.Message));
        }
    }
}
