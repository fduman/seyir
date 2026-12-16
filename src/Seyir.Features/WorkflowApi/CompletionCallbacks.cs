using System.Text;
using Grpc.Core;
using Seyir.Core.Nexus;
using Temporalio.Api.Common.V1;

namespace Seyir.Features.WorkflowApi;

/// <summary>Başlatma isteğindeki tamamlanma geri çağrılarının doğrulaması (Temporal: common/callbacks validator; mesajlar onunki).</summary>
internal static class CompletionCallbacks
{
    /// <summary>Temporal: frontend.callbackURLMaxLength.</summary>
    internal const int MaxUrlLength = 1_000;

    /// <summary>Bir geri çağrının başlıklarının toplam boyutu (Temporal: frontend.callbackHeaderMaxLength).</summary>
    internal const int MaxHeaderBytes = 8_192;

    /// <summary>
    /// Doğrulanmış kopyalar (başlık adları küçük harf). Yalnızca küme içi adres (<see cref="NexusCallbacks.SystemUrl"/>) kabul
    /// edilir: Temporal'da da dış adresler yönetici izin verene kadar reddedilir.
    /// </summary>
    internal static IReadOnlyList<Callback> Validate(IReadOnlyCollection<Callback> callbacks, int maxCount)
    {
        if (callbacks.Count == 0)
        {
            return [];
        }
        if (callbacks.Count > maxCount)
        {
            throw Invalid($"cannot attach more than {maxCount} callbacks to an execution");
        }
        var result = new List<Callback>(callbacks.Count);
        foreach (var callback in callbacks)
        {
            if (callback.VariantCase != Callback.VariantOneofCase.Nexus)
            {
                throw new RpcException(new Status(StatusCode.Unimplemented, $"unknown callback variant: {callback.VariantCase}"));
            }
            string url = callback.Nexus.Url;
            if (url.Length > MaxUrlLength)
            {
                throw Invalid($"invalid url: url length longer than max length allowed of {MaxUrlLength}");
            }
            if (url != NexusCallbacks.SystemUrl)
            {
                throw Invalid($"invalid url: url does not match any configured callback address: {url}");
            }
            RequestLinks.Validate(callback.Links);
            var normalized = new Callback { Nexus = new Callback.Types.Nexus { Url = url }, Links = { callback.Links } };
            int headerBytes = 0;
            foreach (var (key, value) in callback.Nexus.Header)
            {
                headerBytes += Encoding.UTF8.GetByteCount(key) + Encoding.UTF8.GetByteCount(value);
                normalized.Nexus.Header[key.ToLowerInvariant()] = value;
            }
            if (headerBytes > MaxHeaderBytes)
            {
                throw Invalid($"invalid header: header size longer than max allowed size of {MaxHeaderBytes}");
            }
            result.Add(normalized);
        }
        return result;
    }

    /// <summary>İsteğin linklerinden geri çağrılarda da olanlar çıkarılır (Temporal: dedupLinksFromCallbacks): SDK'lar ikisine de koyar.</summary>
    internal static IReadOnlyList<Link> WithoutDuplicates(IReadOnlyList<Link> links, IReadOnlyList<Callback> callbacks) =>
        callbacks.Count == 0 || links.Count == 0 ? links : [.. links.Where(link => !callbacks.Any(c => c.Links.Contains(link)))];

    private static RpcException Invalid(string message) => new(new Status(StatusCode.InvalidArgument, message));
}
