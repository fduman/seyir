using System.Text;
using System.Text.Json;
using Google.Protobuf;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.Query.V1;
using Temporalio.Api.Sdk.V1;
using Temporalio.Api.Update.V1;
using Temporalio.Api.WorkflowService.V1;

namespace Seyir.Ui.Services;

/// <summary>Bir query'nin sonucu: cevap metni ya da (run kapanmışsa ve istenmişse) reddedilme durumu.</summary>
public sealed record QueryOutcome(string Text, WorkflowExecutionStatus? RejectedStatus = null);

/// <summary>
/// Bir Update'in sonucu: başarılıysa cevap metni, değilse hata zinciri. <see cref="Completed"/> false ise sunucu süre içinde
/// sonuç vermedi (update sürüyor olabilir).
/// </summary>
public sealed record UpdateOutcome(bool Succeeded, string Text, string UpdateId, bool Completed = true);

/// <summary>
/// Çalışan workflow'la etkileşim (plan G1): query (yığın izi ve workflow'un tanımları dahil) ve Update. Query yalnızca okur;
/// Update değiştirir ve salt-okunur ayarda sunucuya gitmeden reddedilir.
/// </summary>
public sealed partial class SeyirApi
{
    /// <summary>SDK'ların yerleşik yığın izi query'si (Temporal UI'ın "Call Stack"i).</summary>
    public const string StackTraceQuery = "__stack_trace";

    /// <summary>SDK'ların yerleşik tanım query'si: workflow'un query, signal ve update handler'ları.</summary>
    public const string MetadataQuery = "__temporal_workflow_metadata";

    /// <summary>
    /// Temporal: QueryWorkflow. Worker çalışmıyorsa sunucu süre sonunda cevap verir; arayüz <see cref="DefaultTimeout"/>'tan uzun
    /// beklemez. Worker query'yi reddederse (bilinmeyen ad, hata) <c>InvalidArgument</c> yükselir.
    /// </summary>
    public async Task<QueryOutcome> QueryAsync(string ns, string workflowId, string runId, string queryType, Payloads? args, CancellationToken ct)
    {
        var response = await QueryRawAsync(ns, workflowId, runId, queryType, args, ct);
        return response.QueryRejected is { } rejected
            ? new QueryOutcome("", rejected.Status)
            : new QueryOutcome(PayloadText.Of(response.QueryResult));
    }

    /// <summary>
    /// Workflow'un tanımları (<see cref="MetadataQuery"/>); SDK desteklemiyorsa ya da cevap çözülemezse null. Worker yoksa
    /// sunucu hatası yükselir.
    /// </summary>
    public async Task<WorkflowMetadata?> MetadataAsync(string ns, string workflowId, string runId, CancellationToken ct)
    {
        var response = await QueryRawAsync(ns, workflowId, runId, MetadataQuery, null, ct);
        return response.QueryResult?.Payloads_.FirstOrDefault() is { } payload ? DecodeMetadata(payload) : null;
    }

    /// <summary>Tanım cevabı: SDK'lar <c>json/protobuf</c> ya da <c>binary/protobuf</c> olarak döner.</summary>
    public static WorkflowMetadata? DecodeMetadata(Payload payload)
    {
        ArgumentNullException.ThrowIfNull(payload);
        string encoding = payload.Metadata.TryGetValue("encoding", out var e) ? e.ToStringUtf8() : "";
        try
        {
            return encoding switch
            {
                "json/protobuf" => JsonParser.Default.Parse<WorkflowMetadata>(payload.Data.ToStringUtf8()),
                "binary/protobuf" => WorkflowMetadata.Parser.ParseFrom(payload.Data),
                _ => null,
            };
        }
        catch (Exception ex) when (ex is InvalidProtocolBufferException or InvalidJsonException or FormatException)
        {
            return null;
        }
    }

    private async Task<QueryWorkflowResponse> QueryRawAsync(string ns, string workflowId, string runId, string queryType, Payloads? args, CancellationToken ct) =>
        await workflows.QueryWorkflowAsync(new QueryWorkflowRequest
        {
            Namespace = ns,
            Execution = new WorkflowExecution { WorkflowId = workflowId, RunId = runId },
            Query = new WorkflowQuery { QueryType = queryType, QueryArgs = args },
        }, deadline: Deadline, cancellationToken: ct);

    /// <summary>
    /// Temporal: UpdateWorkflowExecution, tamamlanana kadar bekler. Aynı <paramref name="updateId"/> ile yeniden denemek aynı
    /// Update'in sonucunu döner. Validator reddederse ya da handler hata verirse sonuç başarısızdır (istisna değil).
    /// </summary>
    public async Task<UpdateOutcome> UpdateAsync(string ns, string workflowId, string runId, string name, Payloads? args, string updateId, CancellationToken ct)
    {
        RequireWritable();
        var response = await workflows.UpdateWorkflowExecutionAsync(new UpdateWorkflowExecutionRequest
        {
            Namespace = ns,
            WorkflowExecution = new WorkflowExecution { WorkflowId = workflowId, RunId = runId },
            WaitPolicy = new WaitPolicy { LifecycleStage = UpdateWorkflowExecutionLifecycleStage.Completed },
            Request = new Request
            {
                Meta = new Meta { UpdateId = updateId, Identity = Identity },
                Input = new Input { Name = name, Args = args },
            },
        }, deadline: Deadline, cancellationToken: ct);
        return OutcomeOf(response.Outcome, updateId);
    }

    private static UpdateOutcome OutcomeOf(Outcome? outcome, string updateId) => outcome switch
    {
        { Success: { } success } => new UpdateOutcome(true, PayloadText.Of(success), updateId),
        { Failure: { } failure } => new UpdateOutcome(false, WorkflowOutcome.FailureText(failure), updateId),
        _ => new UpdateOutcome(false, "Update tamamlanmadı (sunucu sonucu vermedi).", updateId, Completed: false),
    };

    /// <summary>
    /// Kullanıcının yazdığı argümanlar: boşsa argüman yok; <paramref name="spread"/> ise JSON dizisinin her elemanı ayrı argüman,
    /// değilse yazılan değer tek argüman (<c>json/plain</c>). Geçersiz JSON <see cref="JsonException"/>; spread'de dizi değilse
    /// <see cref="FormatException"/>.
    /// </summary>
    public static Payloads? JsonArgs(string? json, bool spread)
    {
        if (string.IsNullOrWhiteSpace(json))
        {
            return null;
        }
        if (!spread)
        {
            return PayloadText.JsonPayloads(json);
        }
        using var doc = JsonDocument.Parse(json);
        if (doc.RootElement.ValueKind != JsonValueKind.Array)
        {
            throw new FormatException("Ayrı argümanlar için bir JSON dizisi yazın (ör. [\"a\", 1]).");
        }
        var payloads = new Payloads();
        foreach (var item in doc.RootElement.EnumerateArray())
        {
            payloads.Payloads_.Add(new Payload
            {
                Metadata = { ["encoding"] = ByteString.CopyFromUtf8("json/plain") },
                Data = ByteString.CopyFrom(Encoding.UTF8.GetBytes(item.GetRawText())),
            });
        }
        return payloads;
    }
}
