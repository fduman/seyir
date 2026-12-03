using System.Globalization;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using Google.Protobuf;
using Temporalio.Api.Common.V1;
using Temporalio.Api.History.V1;

namespace Seyir.Ui.Services;

/// <summary>
/// Payload'ların ve olay ayrıntılarının okunur metni. Arayüz veri dönüştürücüsü (codec) bilmez: <c>json/plain</c> ve
/// <c>json/protobuf</c> JSON olarak, <c>binary/null</c> "null" olarak, küçük <c>binary/plain</c> base64 olarak, diğerleri
/// kodlama adı ve boyutuyla gösterilir (şifreli ya da sıkıştırılmış veri okunmaz).
/// </summary>
public static class PayloadText
{
    /// <summary>Base64 olarak gösterilen en büyük <c>binary/plain</c> payload.</summary>
    private const int MaxInlineBinary = 64;

    private static readonly JsonFormatter Json = new(JsonFormatter.Settings.Default.WithIndentation());

    /// <summary>JSON metni; sayfa zaten HTML olarak kodlandığından tırnak ve Türkçe karakterler kaçırılmaz.</summary>
    private static readonly JsonSerializerOptions Relaxed = new() { Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping };

    public static string Of(Payload? payload)
    {
        if (payload is null)
        {
            return "";
        }
        string encoding = EncodingOf(payload);
        return encoding switch
        {
            "json/plain" or "json/protobuf" => Readable(payload.Data.ToStringUtf8()),
            "binary/null" => "null",
            "binary/plain" when payload.Data.Length <= MaxInlineBinary => payload.Data.ToBase64(),
            _ => $"<{(encoding.Length == 0 ? "kodlamasız" : encoding)}, {payload.Data.Length} bayt>",
        };
    }

    /// <summary>
    /// JSON metni kaçışsız yazılır (SDK'lar ü, ş gibi karakterleri ve tırnağı <c>\u00FC</c> biçiminde kaçırır): değer aynı kalır,
    /// yalnızca okunur hale gelir. Geçersiz JSON olduğu gibi döner.
    /// </summary>
    public static string Readable(string json)
    {
        if (!json.Contains("\\u", StringComparison.Ordinal))
        {
            return json;
        }
        try
        {
            using var doc = JsonDocument.Parse(json);
            using var buffer = new MemoryStream();
            using (var writer = new Utf8JsonWriter(buffer, new JsonWriterOptions { Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping }))
            {
                doc.WriteTo(writer);
            }
            return Encoding.UTF8.GetString(buffer.ToArray());
        }
        catch (JsonException)
        {
            return json;
        }
    }

    /// <summary>Birden çok payload, satır satır.</summary>
    public static string Of(Payloads? payloads) =>
        payloads is null || payloads.Payloads_.Count == 0 ? "" : string.Join(Environment.NewLine, payloads.Payloads_.Select(Of));

    /// <summary>
    /// Kullanıcının yazdığı JSON tek bir <c>json/plain</c> payload olarak (SDK'ların varsayılan dönüştürücüsünün biçimi); boşsa
    /// payload yok. Geçersiz JSON <see cref="JsonException"/> fırlatır.
    /// </summary>
    public static Payloads? JsonPayloads(string? json)
    {
        if (string.IsNullOrWhiteSpace(json))
        {
            return null;
        }
        using (JsonDocument.Parse(json))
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

    /// <summary>
    /// Olayın öznitelikleri JSON olarak. Payload verisi ve metadata değerleri okunur hale getirilir: kopyada her biri benzersiz
    /// bir yer tutucuyla değiştirilir, JSON'a çevrilir, yer tutucular okunur metinle değiştirilir (başka alanlardaki aynı metne
    /// dokunulmaz). JSON payload'lar ham JSON olarak gömülür.
    /// </summary>
    public static string AttributesOf(HistoryEvent e)
    {
        ArgumentNullException.ThrowIfNull(e);
        var oneof = HistoryEvent.Descriptor.Oneofs.First(o => o.Name == "attributes");
        if (oneof.Accessor.GetCaseFieldDescriptor(e) is not { } field || field.Accessor.GetValue(e) is not IMessage attributes)
        {
            return "";
        }
        var copy = attributes.Descriptor.Parser.ParseFrom(attributes.ToByteString());
        var renderings = new List<string>();
        MarkPayloads(copy, renderings);
        var json = new StringBuilder(Json.Format(copy));
        for (int i = 0; i < renderings.Count; i++)
        {
            json.Replace($"\"{ByteString.CopyFromUtf8(Marker(i)).ToBase64()}\"", renderings[i]);
        }
        return json.ToString();
    }

    private static string Marker(int index) => string.Create(CultureInfo.InvariantCulture, $"\u0001seyir-payload-{index}\u0001");

    /// <summary>Kopyadaki payload verisini ve metadata değerlerini yer tutucularla değiştirir, okunur metinlerini sırayla toplar.</summary>
    private static void MarkPayloads(object? value, List<string> renderings)
    {
        switch (value)
        {
            case Payload p:
                // Veri kodlamaya göre çizilir; metadata yer tutucuyla değişmeden önce.
                string data = RenderData(p);
                foreach (string key in p.Metadata.Keys.ToList())
                {
                    renderings.Add(JsonSerializer.Serialize(p.Metadata[key].ToStringUtf8(), Relaxed));
                    p.Metadata[key] = ByteString.CopyFromUtf8(Marker(renderings.Count - 1));
                }
                renderings.Add(data);
                p.Data = ByteString.CopyFromUtf8(Marker(renderings.Count - 1));
                break;
            case System.Collections.IDictionary map:
                foreach (object? item in map.Values)
                {
                    MarkPayloads(item, renderings);
                }
                break;
            case IMessage message:
                foreach (var field in message.Descriptor.Fields.InFieldNumberOrder())
                {
                    if (field.FieldType == Google.Protobuf.Reflection.FieldType.Message)
                    {
                        MarkPayloads(field.Accessor.GetValue(message), renderings);
                    }
                }
                break;
            case System.Collections.IEnumerable items and not string:
                foreach (object? item in items)
                {
                    MarkPayloads(item, renderings);
                }
                break;
        }
    }

    /// <summary>Payload verisinin JSON'daki yeri: geçerli JSON ise ham, değilse metin.</summary>
    private static string RenderData(Payload p)
    {
        string encoding = EncodingOf(p);
        if (encoding is "json/plain" or "json/protobuf")
        {
            string text = p.Data.ToStringUtf8();
            try
            {
                using (JsonDocument.Parse(text))
                {
                }
                return Readable(text);
            }
            catch (JsonException)
            {
            }
        }
        return encoding == "binary/null" ? "null" : JsonSerializer.Serialize(Of(p), Relaxed);
    }

    private static string EncodingOf(Payload payload) =>
        payload.Metadata.TryGetValue("encoding", out var e) ? e.ToStringUtf8() : "";
}
