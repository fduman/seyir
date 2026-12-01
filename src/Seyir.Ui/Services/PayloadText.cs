using System.Text;
using Google.Protobuf;
using Google.Protobuf.Reflection;
using Temporalio.Api.Common.V1;
using Temporalio.Api.History.V1;

namespace Seyir.Ui.Services;

/// <summary>
/// Payload'ların ve olay ayrıntılarının okunur metni. Arayüz veri dönüştürücüsü (codec) bilmez: <c>json/plain</c> metin olarak,
/// <c>binary/null</c> "null" olarak, diğerleri kodlama adı ve boyutuyla gösterilir (şifreli ya da sıkıştırılmış veri okunmaz).
/// </summary>
public static class PayloadText
{
    private static readonly JsonFormatter Json = new(JsonFormatter.Settings.Default.WithIndentation());

    public static string Of(Payload? payload)
    {
        if (payload is null)
        {
            return "";
        }
        string encoding = payload.Metadata.TryGetValue("encoding", out var e) ? e.ToStringUtf8() : "";
        return encoding switch
        {
            "json/plain" => payload.Data.ToStringUtf8(),
            "binary/null" => "null",
            _ => $"<{(encoding.Length == 0 ? "kodlamasız" : encoding)}, {payload.Data.Length} bayt>",
        };
    }

    /// <summary>
    /// Kullanıcının yazdığı JSON tek bir <c>json/plain</c> payload olarak (SDK'ların varsayılan dönüştürücüsünün biçimi); boşsa
    /// payload yok. Geçersiz JSON <see cref="System.Text.Json.JsonException"/> fırlatır.
    /// </summary>
    public static Payloads? JsonPayloads(string? json)
    {
        if (string.IsNullOrWhiteSpace(json))
        {
            return null;
        }
        using (System.Text.Json.JsonDocument.Parse(json))
        {
        }
        return new Payloads
        {
            Payloads_ =
            {
                new Payload { Metadata = { ["encoding"] = ByteString.CopyFromUtf8("json/plain") }, Data = ByteString.CopyFromUtf8(json.Trim()) },
            },
        };
    }

    /// <summary>Birden çok payload, satır satır.</summary>
    public static string Of(Payloads? payloads) =>
        payloads is null || payloads.Payloads_.Count == 0 ? "" : string.Join(Environment.NewLine, payloads.Payloads_.Select(Of));

    /// <summary>Olayın öznitelikleri JSON olarak; payload'lar okunur metne çevrilir.</summary>
    public static string AttributesOf(HistoryEvent e)
    {
        ArgumentNullException.ThrowIfNull(e);
        var oneof = HistoryEvent.Descriptor.Oneofs.First(o => o.Name == "attributes");
        if (oneof.Accessor.GetCaseFieldDescriptor(e) is not { } field || field.Accessor.GetValue(e) is not IMessage attributes)
        {
            return "";
        }
        var copy = attributes.Descriptor.Parser.ParseFrom(attributes.ToByteString());
        var readable = new StringBuilder(Json.Format(copy));
        ReplacePayloads(copy, readable);
        return readable.ToString();
    }

    /// <summary>JSON'daki base64 payload verisini okunur metinle değiştirir (alt mesajlar, listeler ve haritalar dahil).</summary>
    private static void ReplacePayloads(object? value, StringBuilder json)
    {
        switch (value)
        {
            case Payload p:
                Replace(p, json);
                break;
            case System.Collections.IDictionary map:
                foreach (object? item in map.Values)
                {
                    ReplacePayloads(item, json);
                }
                break;
            case IMessage message:
                foreach (var field in message.Descriptor.Fields.InFieldNumberOrder())
                {
                    if (field.FieldType == FieldType.Message)
                    {
                        ReplacePayloads(field.Accessor.GetValue(message), json);
                    }
                }
                break;
            case System.Collections.IEnumerable items and not string:
                foreach (object? item in items)
                {
                    ReplacePayloads(item, json);
                }
                break;
        }
    }

    private static void Replace(Payload payload, StringBuilder json)
    {
        if (payload.Data.IsEmpty)
        {
            return;
        }
        string base64 = $"\"{payload.Data.ToBase64()}\"";
        string text = Of(payload);
        json.Replace(base64, JsonEncodedString(text));
    }

    /// <summary>JSON metni; sayfa zaten HTML olarak kodlandığından tırnak ve Türkçe karakterler kaçırılmaz.</summary>
    private static readonly System.Text.Json.JsonSerializerOptions Relaxed =
        new() { Encoder = System.Text.Encodings.Web.JavaScriptEncoder.UnsafeRelaxedJsonEscaping };

    private static string JsonEncodedString(string text) => System.Text.Json.JsonSerializer.Serialize(text, Relaxed);
}
