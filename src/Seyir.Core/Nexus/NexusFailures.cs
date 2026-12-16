using System.Buffers.Text;
using System.Text.Json;
using Google.Protobuf;
using Seyir.Core.Lanes;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.Failure.V1;
using NexusFailure = Temporalio.Api.Nexus.V1.Failure;

namespace Seyir.Core.Nexus;

/// <summary>
/// Worker'ın Nexus cevabının anlamı (Temporal: common/nexus dispatch_outcome ve failure). Cevap üç biçimde gelir: işlemin
/// sonucu, handler'ın hatası (yeni SDK'larda Temporal hatası, eskilerde <c>HandlerError</c>) ve süre aşımı.
/// </summary>
public static class NexusFailures
{
    private const string TemporalFailureType = "temporal.api.failure.v1.Failure";

    /// <summary>Handler hata türleri (Nexus belirtimi).</summary>
    public const string NotFound = "NOT_FOUND";
    public const string NotImplemented = "NOT_IMPLEMENTED";
    public const string Internal = "INTERNAL";
    public const string UpstreamTimeout = "UPSTREAM_TIMEOUT";

    private static readonly JsonParser Json = new(JsonParser.Settings.Default.WithIgnoreUnknownFields(true));

    /// <summary>
    /// Başlatma isteğinin cevabını işlemin sonucuna çevirir. <c>TargetFailed</c>: hedef sağlıksız görünüyor (cevap
    /// vermedi ya da yeniden denenebilir hata); devre kesici sayar.
    /// </summary>
    /// <param name="maxResultBytes">Eşzamanlı sonucun en büyük boyutu.</param>
    /// <param name="maxTokenBytes">Eşzamansız işlem jetonunun en büyük boyutu.</param>
    /// <param name="jitter">Yeniden denenecekse geri çekilmenin sapması.</param>
    public static (NexusCallOutcome Outcome, bool TargetFailed) Classify(NexusOfferResult answer, int maxResultBytes, int maxTokenBytes, double jitter)
    {
        ArgumentNullException.ThrowIfNull(answer);
        if (CallFailure(answer) is { } failure)
        {
            return FromHandlerFailure(failure, jitter);
        }
#pragma warning disable CS0612 // eski SDK'ların alanları: Temporal hâlâ kabul ediyor
        var start = answer.Response?.StartOperation;
        if (start?.SyncSuccess is { } sync)
        {
            return sync.Payload?.CalculateSize() > maxResultBytes
                ? (new NexusCallOutcome.Failed(ServerFailure("nexus operation result exceeds size limit")), false)
                : (new NexusCallOutcome.Completed(sync.Payload, NexusLinks.ToTemporal(sync.Links)), false);
        }
        if (start?.AsyncSuccess is { } started)
        {
            string token = started.OperationToken.Length > 0 ? started.OperationToken : started.OperationId;
            return token.Length == 0 || System.Text.Encoding.UTF8.GetByteCount(token) > maxTokenBytes
                ? (new NexusCallOutcome.Failed(ServerFailure("invalid operation token")), false)
                : (new NexusCallOutcome.Started(token, NexusLinks.ToTemporal(started.Links)), false);
        }
        if (start?.Failure is { } operationFailure)
        {
            return (operationFailure.CanceledFailureInfo is not null
                ? new NexusCallOutcome.Canceled(operationFailure)
                : new NexusCallOutcome.Failed(operationFailure), false);
        }
        if (start?.OperationError is { } operationError)
        {
            var cause = ToTemporal(operationError.Failure ?? new NexusFailure());
            var wrapper = new Failure { Message = cause.Message, Cause = cause };
            if (operationError.OperationState == "canceled")
            {
                wrapper.CanceledFailureInfo = new CanceledFailureInfo();
                return (new NexusCallOutcome.Canceled(wrapper), false);
            }
            wrapper.ApplicationFailureInfo = new ApplicationFailureInfo { Type = "OperationError", NonRetryable = true };
            return (new NexusCallOutcome.Failed(wrapper), false);
        }
#pragma warning restore CS0612
        return FromHandlerFailure(HandlerFailure(Internal, "empty outcome"), jitter);
    }

    /// <summary>İptal isteğinin cevabı: handler isteği aldıysa null, almadıysa hatası ve yeniden denenip denenmeyeceği.</summary>
    public static (Failure? Failure, bool Retryable) ClassifyCancel(NexusOfferResult answer)
    {
        ArgumentNullException.ThrowIfNull(answer);
        var failure = CallFailure(answer) ?? (answer.Response?.CancelOperation is null ? HandlerFailure(Internal, "empty outcome") : null);
        return (failure, failure is not null && IsRetryable(failure.NexusHandlerFailureInfo));
    }

    /// <summary>Çağrının metrikteki sonucu (Temporal: startCallOutcomeTag, cancelCallOutcomeTag).</summary>
    public static string OutcomeTag(NexusOfferResult answer)
    {
        ArgumentNullException.ThrowIfNull(answer);
        if (answer.TimedOut)
        {
            return "request-timeout";
        }
        if (CallFailure(answer) is { } failure)
        {
            return failure.NexusHandlerFailureInfo is { } info ? "handler-error:" + KnownType(info.Type) : "unknown-error";
        }
#pragma warning disable CS0612 // eski SDK'ların alanı
        return answer.Response switch
        {
            { StartOperation.SyncSuccess: not null } or { CancelOperation: not null } => "successful",
            { StartOperation.AsyncSuccess: not null } => "pending",
            { StartOperation: { Failure.CanceledFailureInfo: not null } or { OperationError.OperationState: "canceled" } } => "operation-unsuccessful:canceled",
            { StartOperation: { Failure: not null } or { OperationError: not null } } => "operation-unsuccessful:failed",
            _ => "unknown-error",
        };
#pragma warning restore CS0612
    }

    /// <summary>Tür worker'dan gelir: etiket yalnızca belirtimdeki adları taşır (sınırsız etiket olmasın).</summary>
    private static string KnownType(string type) => type is "BAD_REQUEST" or "UNAUTHENTICATED" or "UNAUTHORIZED" or NotFound or "CONFLICT" or "RESOURCE_EXHAUSTED"
        or Internal or NotImplemented or "UNAVAILABLE" or "REQUEST_TIMEOUT" or UpstreamTimeout ? type : "UNKNOWN";

    /// <summary>Handler'ın hatası ya da cevap vermemesi; cevap verdiyse null.</summary>
    private static Failure? CallFailure(NexusOfferResult answer)
    {
        if (answer.TimedOut)
        {
            return HandlerFailure(UpstreamTimeout, "upstream timeout");
        }
        if (answer.Failure is { } failure)
        {
            return failure;
        }
        if (answer.HandlerError is not { } error)
        {
            return null;
        }
        var converted = HandlerFailure(error.ErrorType, "");
        converted.NexusHandlerFailureInfo.RetryBehavior = error.RetryBehavior;
        if (error.Failure is { } cause)
        {
            converted.Cause = ToTemporal(cause);
        }
        return converted;
    }

    private static (NexusCallOutcome, bool) FromHandlerFailure(Failure failure, double jitter) => IsRetryable(failure.NexusHandlerFailureInfo)
        ? (new NexusCallOutcome.Retry(failure, jitter), true)
        : (new NexusCallOutcome.Failed(failure), false);

    /// <summary>Handler hatası yeniden denenir mi: hatanın kendi kararı, yoksa türünün varsayılanı. Bilinmeyen tür denenir.</summary>
    internal static bool IsRetryable(NexusHandlerFailureInfo? info) => info?.RetryBehavior switch
    {
        NexusHandlerErrorRetryBehavior.Retryable => true,
        NexusHandlerErrorRetryBehavior.NonRetryable => false,
        _ => info?.Type is not ("BAD_REQUEST" or "UNAUTHENTICATED" or "UNAUTHORIZED" or NotFound or "CONFLICT" or NotImplemented),
    };

    /// <summary>Sunucunun kendi ürettiği handler hatası.</summary>
    public static Failure HandlerFailure(string type, string message) => new()
    {
        Message = message,
        NexusHandlerFailureInfo = new NexusHandlerFailureInfo { Type = type },
    };

    private static Failure ServerFailure(string message) => new()
    {
        Message = message,
        ServerFailureInfo = new ServerFailureInfo { NonRetryable = true },
    };

    /// <summary>Nexus'un dilden bağımsız hatası → Temporal hatası. Çözülemeyen ayrıntı düşer, ileti kalır.</summary>
    internal static Failure ToTemporal(NexusFailure failure)
    {
        try
        {
            return Convert(failure);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // Ayrıntıyı worker yazar: hangi çözücünün ne atacağına güvenilmez. Kaçan istisna cevabı yazdırmaz, handler yeniden çağrılırdı.
            return new Failure { Message = failure.Message, ApplicationFailureInfo = new ApplicationFailureInfo { Type = "NexusFailure" } };
        }
    }

    private static Failure Convert(NexusFailure f)
    {
        string type = f.Metadata.GetValueOrDefault("type", "");
        Failure result;
        switch (type)
        {
            case TemporalFailureType:
                result = f.Details.IsEmpty ? new Failure() : Json.Parse<Failure>(f.Details.ToStringUtf8());
                break;
            case "nexus.OperationError":
                using (var details = JsonDocument.Parse(f.Details.Memory))
                {
                    result = Text(details, "state") == "canceled"
                        ? new Failure { CanceledFailureInfo = new CanceledFailureInfo() }
                        : new Failure { ApplicationFailureInfo = new ApplicationFailureInfo { Type = "OperationError", NonRetryable = true } };
                }
                break;
            case "nexus.HandlerError":
                using (var details = JsonDocument.Parse(f.Details.Memory))
                {
                    result = HandlerFailure(Text(details, "type"), "");
                    if (details.RootElement.TryGetProperty("retryableOverride", out var retryable) && retryable.ValueKind is JsonValueKind.True or JsonValueKind.False)
                    {
                        result.NexusHandlerFailureInfo.RetryBehavior = retryable.GetBoolean()
                            ? NexusHandlerErrorRetryBehavior.Retryable
                            : NexusHandlerErrorRetryBehavior.NonRetryable;
                    }
                    if (Text(details, "encodedAttributes") is { Length: > 0 } attributes)
                    {
                        result.EncodedAttributes = Json.Parse<Payload>(System.Text.Encoding.UTF8.GetString(Base64Url.DecodeFromChars(attributes)));
                    }
                }
                break;
            default:
                result = new Failure();
                if (f.Metadata.Count > 0 || !f.Details.IsEmpty)
                {
                    result.ApplicationFailureInfo = new ApplicationFailureInfo { Type = "NexusFailure", Details = Opaque(f) };
                }
                break;
        }
        result.Message = f.Message;
        result.StackTrace = f.StackTrace;
        if (f.Cause is { } cause)
        {
            result.Cause = Convert(cause);
        }
        return result;
    }

    private static string Text(JsonDocument document, string name) =>
        document.RootElement.TryGetProperty(name, out var value) && value.ValueKind == JsonValueKind.String ? value.GetString()! : "";

    /// <summary>Türü tanınmayan hata olduğu gibi (metadata ve ayrıntı) JSON payload'ına.</summary>
    private static Payloads Opaque(NexusFailure f)
    {
        using var buffer = new MemoryStream();
        using (var writer = new Utf8JsonWriter(buffer))
        {
            writer.WriteStartObject();
            if (f.Metadata.Count > 0)
            {
                writer.WriteStartObject("metadata");
                foreach (var (key, value) in f.Metadata)
                {
                    writer.WriteString(key, value);
                }
                writer.WriteEndObject();
            }
            if (!f.Details.IsEmpty)
            {
                writer.WritePropertyName("details");
                writer.WriteRawValue(f.Details.Span);
            }
            writer.WriteEndObject();
        }
        return new Payloads
        {
            Payloads_ = { new Payload { Metadata = { ["encoding"] = ByteString.CopyFromUtf8("json/plain") }, Data = ByteString.CopyFrom(buffer.ToArray()) } },
        };
    }
}
