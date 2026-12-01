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
/// <see cref="SearchAttributeRegistry.RefreshInterval"/> sonra görür. Diğer RPC'ler Unimplemented.
/// </summary>
public sealed class OperatorServiceEndpoint(SeyirNode node) : OperatorService.OperatorServiceBase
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
            if (string.IsNullOrWhiteSpace(name) || name.Length > MaxNameLength)
            {
                throw Invalid($"Search attribute name '{name}' is not valid: it must be 1 to {MaxNameLength} characters.");
            }
            if (SearchAttributeSchema.IsReserved(name))
            {
                throw Invalid($"Search attribute {name} is reserved by system.");
            }
            attributes[name] = IndexedTypes.From(type) ?? throw Invalid($"Unknown search attribute type: {type}.");
        }
        await RunAsync(() => node.SearchAttributes.AddAsync(RealmOf(request.Namespace), attributes, context.CancellationToken));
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
        await RunAsync(() => node.SearchAttributes.RemoveAsync(RealmOf(request.Namespace), [.. request.SearchAttributes], context.CancellationToken));
        return new RemoveSearchAttributesResponse();
    }

    public override async Task<ListSearchAttributesResponse> ListSearchAttributes(ListSearchAttributesRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        var schema = await node.SearchAttributes.GetAsync(RealmOf(request.Namespace), context.CancellationToken);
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

    /// <summary>Takma ad uzunluğu sınırı (Temporal SQL'de namespace kaydına yazılır; Seyir'de tabloya).</summary>
    private const int MaxNameLength = 255;

    /// <summary>Temporal SQL: kayıt namespace'e bağlıdır, boş namespace reddedilir.</summary>
    private static RealmId RealmOf(string ns) =>
        string.IsNullOrEmpty(ns) ? throw Invalid("Namespace is not set on request.") : RealmNames.IdOf(ns);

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
