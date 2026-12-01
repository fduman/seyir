using System.Buffers.Binary;
using Google.Protobuf;
using Grpc.Core;
using Seyir.Core;
using Seyir.Core.Flows;
using Seyir.Core.Ports;
using Seyir.Core.Visibility;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Workflow.V1;
using Temporalio.Api.WorkflowService.V1;

namespace Seyir.Features.WorkflowApi;

/// <summary>
/// Görünürlük RPC'leri (Temporal: frontend'in visibility manager'ı). Kayıtlar catalog kuyruğundan eşzamansız yazılır:
/// yeni başlatılan ya da kapanan bir run listeye kısa bir gecikmeyle düşer (Temporal gibi). Görünürlük deposu
/// paylaşılır; istek iletilmez, her düğüm yerel olarak yanıtlar. Sorgu dili Temporal'ınki (SQL visibility kuralları).
/// </summary>
public sealed partial class WorkflowServiceEndpoint
{
    /// <summary>Temporal: frontend.visibilityMaxPageSize.</summary>
    private const int MaxVisibilityPageSize = 1000;

    public override async Task<ListWorkflowExecutionsResponse> ListWorkflowExecutions(ListWorkflowExecutionsRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        var realm = RealmNames.IdOf(NamespaceOf(request.Namespace));
        var query = await ParseQueryAsync(request.Query, realm, context.CancellationToken);
        if (query.GroupBy is not null)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "invalid query: operation is not supported: 'GROUP BY' clause is only supported by CountWorkflowExecutions"));
        }
        int pageSize = request.PageSize <= 0 || request.PageSize > MaxVisibilityPageSize ? MaxVisibilityPageSize : request.PageSize;
        var page = await catalog.ListAsync(new CatalogListRequest(realm, pageSize, ReadPageToken(request.NextPageToken), query.Filter),
            context.CancellationToken);
        var response = new ListWorkflowExecutionsResponse { NextPageToken = WritePageToken(page.Next) };
        foreach (var blob in page.Executions)
        {
            response.Executions.Add(FlowCodec.Decode(blob, WorkflowExecutionInfo.Parser));
        }
        return response;
    }

    public override async Task<CountWorkflowExecutionsResponse> CountWorkflowExecutions(CountWorkflowExecutionsRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        var realm = RealmNames.IdOf(NamespaceOf(request.Namespace));
        var query = await ParseQueryAsync(request.Query, realm, context.CancellationToken);
        var count = await catalog.CountAsync(new CatalogCountRequest(realm, query.Filter, query.GroupBy), context.CancellationToken);
        var response = new CountWorkflowExecutionsResponse { Count = count.Count };
        foreach (var group in count.Groups)
        {
            var aggregation = new CountWorkflowExecutionsResponse.Types.AggregationGroup { Count = group.Count };
            aggregation.GroupValues.Add(GroupPayload(query.GroupBy!, group.Value));
            response.Groups.Add(aggregation);
        }
        return response;
    }

    /// <summary>Temporal: ScanWorkflowExecutions (kullanımdan kalkıyor); List ile aynı sırada ve aynı sorguyla.</summary>
    public override async Task<ScanWorkflowExecutionsResponse> ScanWorkflowExecutions(ScanWorkflowExecutionsRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        var list = await ListWorkflowExecutions(new ListWorkflowExecutionsRequest
        {
            Namespace = request.Namespace,
            PageSize = request.PageSize,
            NextPageToken = request.NextPageToken,
            Query = request.Query,
        }, context);
        var response = new ScanWorkflowExecutionsResponse { NextPageToken = list.NextPageToken };
        response.Executions.Add(list.Executions);
        return response;
    }

    /// <summary>
    /// Temporal: grup değeri Keyword search attribute payload'ı olarak (status adıyla, json/plain, <c>type</c> Keyword;
    /// SDK'lar türü buradan okur); boş değer binary/null.
    /// </summary>
    private static Payload GroupPayload(CatalogColumn column, object? value)
    {
        if (value is null)
        {
            return new Payload { Metadata = { ["encoding"] = ByteString.CopyFromUtf8("binary/null"), ["type"] = ByteString.CopyFromUtf8("Keyword") } };
        }
        string text = column.Name == "status" && value is long status
            ? ((Temporalio.Api.Enums.V1.WorkflowExecutionStatus)(int)status).ToString()
            : Convert.ToString(value, System.Globalization.CultureInfo.InvariantCulture) ?? "";
        return new Payload
        {
            Metadata = { ["encoding"] = ByteString.CopyFromUtf8("json/plain"), ["type"] = ByteString.CopyFromUtf8("Keyword") },
            Data = ByteString.CopyFromUtf8("\"" + System.Text.Json.JsonEncodedText.Encode(text).Value + "\""),
        };
    }

    /// <summary>
    /// Sorguyu realm'in özel search attribute'larıyla çevirir; hatalar Temporal gibi <c>InvalidArgument</c> ve
    /// "invalid query: " önekiyle.
    /// </summary>
    private async ValueTask<VisibilityQuery> ParseQueryAsync(string query, RealmId realm, CancellationToken ct)
    {
        var schema = await node.SearchAttributes.GetAsync(realm, ct);
        try
        {
            return VisibilityQueries.Parse(query ?? "", schema.Custom, node.Options.Time.GetUtcNow());
        }
        catch (VisibilityQueryException ex) when (ex.Message.StartsWith(VisibilityQueryException.InvalidSearchAttribute, StringComparison.Ordinal))
        {
            // Ad başka düğümde yeni kaydedilmiş olabilir: şema bir kez tazelenip yeniden denenir.
            var fresh = await node.SearchAttributes.RefreshAsync(realm, ct);
            try
            {
                return VisibilityQueries.Parse(query ?? "", fresh.Custom, node.Options.Time.GetUtcNow());
            }
            catch (VisibilityQueryException again)
            {
                throw new RpcException(new Status(StatusCode.InvalidArgument, "invalid query: " + again.Message));
            }
        }
        catch (VisibilityQueryException ex)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "invalid query: " + ex.Message));
        }
    }

    /// <summary>
    /// Temporal: GetSearchAttributes (kullanımdan kalkıyor); namespace almaz, SQL'de sistem, önceden tanımlı ve
    /// ayrılmış sütun adlarını döner. Takma adlar OperatorService.ListSearchAttributes'ta.
    /// </summary>
    public override Task<GetSearchAttributesResponse> GetSearchAttributes(GetSearchAttributesRequest request, ServerCallContext context)
    {
        var response = new GetSearchAttributesResponse();
        foreach (var (name, type) in SearchAttributeSchema.SystemAttributes())
        {
            response.Keys[name] = IndexedTypes.Of(type);
        }
        foreach (var (name, column) in VisibilityQueries.PreallocatedColumns)
        {
            response.Keys[name] = IndexedTypes.Of(column.Type);
        }
        return Task.FromResult(response);
    }

    private const byte PageTokenVersion = 1;

    /// <summary>
    /// Sayfa jetonu (34 bayt): sürüm, kapanış var mı, kapanış ve başlangıç (UTC tik, büyük uçlu), run kimliği. Jeton
    /// namespace'e bağlı değildir (Temporal'ınki de değil); başka bir namespace'le kullanılırsa o namespace'in sırasında
    /// aynı noktadan devam eder.
    /// </summary>
    private static ByteString WritePageToken(CatalogCursor? cursor)
    {
        if (cursor is not { } c)
        {
            return ByteString.Empty;
        }
        var bytes = new byte[1 + 1 + 8 + 8 + 16];
        bytes[0] = PageTokenVersion;
        bytes[1] = c.CloseTime is null ? (byte)0 : (byte)1;
        BinaryPrimitives.WriteInt64BigEndian(bytes.AsSpan(2), c.CloseTime?.UtcTicks ?? 0);
        BinaryPrimitives.WriteInt64BigEndian(bytes.AsSpan(10), c.StartTime.UtcTicks);
        c.RunId.TryWriteBytes(bytes.AsSpan(18));
        return ByteString.CopyFrom(bytes);
    }

    private static CatalogCursor? ReadPageToken(ByteString token)
    {
        if (token.IsEmpty)
        {
            return null;
        }
        var span = token.Span;
        if (span.Length != 34 || span[0] != PageTokenVersion || span[1] > 1)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "Invalid NextPageToken."));
        }
        long close = BinaryPrimitives.ReadInt64BigEndian(span[2..]);
        long start = BinaryPrimitives.ReadInt64BigEndian(span[10..]);
        if (close < 0 || close > DateTimeOffset.MaxValue.UtcTicks || start < 0 || start > DateTimeOffset.MaxValue.UtcTicks
            || (span[1] == 0 && close != 0))
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "Invalid NextPageToken."));
        }
        return new CatalogCursor(span[1] == 1 ? new DateTimeOffset(close, TimeSpan.Zero) : null, new DateTimeOffset(start, TimeSpan.Zero),
            new Guid(span[18..34]));
    }
}
