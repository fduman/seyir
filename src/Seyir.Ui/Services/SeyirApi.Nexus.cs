using System.Text.Encodings.Web;
using System.Text.Json;
using Google.Protobuf;
using Grpc.Core;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Nexus.V1;
using Temporalio.Api.OperatorService.V1;
using Endpoint = Temporalio.Api.Nexus.V1.Endpoint;

namespace Seyir.Ui.Services;

/// <summary>Nexus endpoint formundaki değerler. Form yalnızca worker hedefi (namespace + task queue) yazar.</summary>
public sealed record NexusEndpointDraft(string Name, string Namespace, string TaskQueue, string Description)
{
    private static readonly JsonSerializerOptions Relaxed = new() { Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping };

    public static NexusEndpointDraft Of(Endpoint endpoint)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        return new(endpoint.Spec.Name, endpoint.Spec.Target?.Worker?.Namespace ?? "", endpoint.Spec.Target?.Worker?.TaskQueue ?? "",
            DescriptionOf(endpoint.Spec));
    }

    /// <summary>Açıklamanın metni: SDK'lar ve CLI JSON dizgisi olarak saklar; başka kodlamalar <see cref="PayloadText"/> ile yazılır.</summary>
    public static string DescriptionOf(EndpointSpec spec)
    {
        ArgumentNullException.ThrowIfNull(spec);
        if (spec.Description is not { } payload)
        {
            return "";
        }
        try
        {
            using var json = JsonDocument.Parse(payload.Data.Memory);
            if (json.RootElement.ValueKind == JsonValueKind.String)
            {
                return json.RootElement.GetString()!;
            }
        }
        catch (JsonException)
        {
        }
        return PayloadText.Of(payload);
    }

    /// <summary>
    /// Gönderilecek tanım. Düzenlemede (<paramref name="current"/>) değişmeyen açıklama olduğu gibi, dış adresli hedef de
    /// aynen korunur: form onları yazamaz, sessizce bozmamalı.
    /// </summary>
    public EndpointSpec ToSpec(EndpointSpec? current = null)
    {
        var spec = new EndpointSpec
        {
            Name = Name.Trim(),
            Target = current?.Target?.External is not null
                ? current.Target.Clone()
                : new EndpointTarget { Worker = new EndpointTarget.Types.Worker { Namespace = Namespace, TaskQueue = TaskQueue.Trim() } },
        };
        if (current is not null && Description == DescriptionOf(current))
        {
            spec.Description = current.Description?.Clone();
        }
        else if (!string.IsNullOrWhiteSpace(Description))
        {
            spec.Description = new Payload
            {
                Metadata = { ["encoding"] = ByteString.CopyFromUtf8("json/plain") },
                Data = ByteString.CopyFromUtf8(JsonSerializer.Serialize(Description.Trim(), Relaxed)),
            };
        }
        return spec;
    }
}

/// <summary>Nexus endpoint işlemlerinin hata açıklaması.</summary>
public static class NexusEndpointText
{
    public static (string Title, string Detail) Explain(RpcException e)
    {
        ArgumentNullException.ThrowIfNull(e);
        return e.StatusCode switch
        {
            StatusCode.NotFound => ("Endpoint bulunamadı", "Silinmiş olabilir; listeyi yenileyin."),
            StatusCode.AlreadyExists => ("Bu ad kullanılıyor", "Endpoint adları küme genelinde tekildir; başka bir ad seçin."),
            StatusCode.FailedPrecondition when e.Status.Detail.Contains("version mismatch", StringComparison.Ordinal) =>
                ("Endpoint değişmiş", "Siz düzenlerken başka biri değiştirdi; listeyi yenileyip yeniden deneyin."),
            StatusCode.InvalidArgument or StatusCode.FailedPrecondition => ("Sunucu isteği reddetti", e.Status.Detail),
            _ => ("İşlem yapılamadı", UiErrors.Of(e)),
        };
    }
}

public sealed partial class SeyirApi
{
    /// <summary>Temporal: OperatorService.CreateNexusEndpoint.</summary>
    public async Task<Endpoint> CreateNexusEndpointAsync(NexusEndpointDraft draft, CancellationToken ct)
    {
        RequireWritable();
        ArgumentNullException.ThrowIfNull(draft);
        return (await Operators.CreateNexusEndpointAsync(new CreateNexusEndpointRequest { Spec = draft.ToSpec() },
            deadline: Deadline, cancellationToken: ct)).Endpoint;
    }

    /// <summary>
    /// Temporal: OperatorService.UpdateNexusEndpoint. Okunan sürümle gönderilir: arada değişmişse sunucu reddeder.
    /// </summary>
    public async Task<Endpoint> UpdateNexusEndpointAsync(Endpoint current, NexusEndpointDraft draft, CancellationToken ct)
    {
        RequireWritable();
        ArgumentNullException.ThrowIfNull(current);
        ArgumentNullException.ThrowIfNull(draft);
        return (await Operators.UpdateNexusEndpointAsync(
            new UpdateNexusEndpointRequest { Id = current.Id, Version = current.Version, Spec = draft.ToSpec(current.Spec) },
            deadline: Deadline, cancellationToken: ct)).Endpoint;
    }

    /// <summary>Temporal: OperatorService.DeleteNexusEndpoint.</summary>
    public async Task DeleteNexusEndpointAsync(Endpoint current, CancellationToken ct)
    {
        RequireWritable();
        ArgumentNullException.ThrowIfNull(current);
        await Operators.DeleteNexusEndpointAsync(new DeleteNexusEndpointRequest { Id = current.Id, Version = current.Version },
            deadline: Deadline, cancellationToken: ct);
    }
}
