using System.Buffers.Binary;
using Google.Protobuf;
using Grpc.Core;
using Seyir.Core;
using Seyir.Core.Flows;
using Seyir.Core.Ports;
using Temporalio.Api.Workflow.V1;
using Temporalio.Api.WorkflowService.V1;

namespace Seyir.Features.WorkflowApi;

/// <summary>
/// Görünürlük RPC'leri (Temporal: frontend'in visibility manager'ı). Kayıtlar catalog kuyruğundan eşzamansız yazılır:
/// yeni başlatılan ya da kapanan bir run listeye kısa bir gecikmeyle düşer (Temporal gibi). Görünürlük deposu
/// paylaşılır; istek iletilmez, her düğüm yerel olarak yanıtlar. Sorgu dili henüz yok: boş olmayan sorgu reddedilir.
/// </summary>
public sealed partial class WorkflowServiceEndpoint
{
    /// <summary>Temporal: frontend.visibilityMaxPageSize.</summary>
    private const int MaxVisibilityPageSize = 1000;

    public override async Task<ListWorkflowExecutionsResponse> ListWorkflowExecutions(ListWorkflowExecutionsRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        RequireNoQuery(request.Query);
        int pageSize = request.PageSize <= 0 || request.PageSize > MaxVisibilityPageSize ? MaxVisibilityPageSize : request.PageSize;
        var realm = RealmNames.IdOf(NamespaceOf(request.Namespace));
        var page = await catalog.ListAsync(new CatalogListRequest(realm, pageSize, ReadPageToken(request.NextPageToken)), context.CancellationToken);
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
        RequireNoQuery(request.Query);
        var realm = RealmNames.IdOf(NamespaceOf(request.Namespace));
        return new CountWorkflowExecutionsResponse { Count = await catalog.CountAsync(realm, context.CancellationToken) };
    }

    private static void RequireNoQuery(string query)
    {
        if (!string.IsNullOrWhiteSpace(query))
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "Visibility queries are not supported yet; only an empty query is accepted."));
        }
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
