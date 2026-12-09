using System.Buffers.Binary;
using System.Runtime.InteropServices;
using System.Text;
using MongoDB.Bson;
using Seyir.Core.Ports;

namespace Seyir.Persistence.Mongo;

/// <summary>
/// Sıralı taranan koleksiyonların ikili <c>_id</c> anahtarları. Mongo aynı uzunluktaki ikili değerleri bayt bayt
/// karşılaştırır; alanlar büyük uçlu (big-endian) ve işaret biti çevrilmiş yazıldığı için bayt sırası sayısal sırayla
/// aynıdır. Böylece PostgreSQL'deki satır-değer karşılaştırması <c>(fire_at, task_no) &gt;= (x, y)</c> tek bir
/// <c>_id</c> aralığına döner ve ikincil indeks gerekmez.
/// </summary>
internal static class MongoKeys
{
    public static void WriteInt32(Span<byte> span, int value) =>
        BinaryPrimitives.WriteUInt32BigEndian(span, unchecked((uint)value ^ 0x8000_0000u));

    public static void WriteInt64(Span<byte> span, long value) =>
        BinaryPrimitives.WriteUInt64BigEndian(span, unchecked((ulong)value ^ 0x8000_0000_0000_0000ul));

    public static int ReadInt32(ReadOnlySpan<byte> span) =>
        unchecked((int)(BinaryPrimitives.ReadUInt32BigEndian(span) ^ 0x8000_0000u));

    public static long ReadInt64(ReadOnlySpan<byte> span) =>
        unchecked((long)(BinaryPrimitives.ReadUInt64BigEndian(span) ^ 0x8000_0000_0000_0000ul));

    /// <summary>Guid'in RFC 4122 (büyük uçlu) baytları: bayt sırası UUIDv7'nin zaman sırasıyla aynıdır.</summary>
    public static void WriteGuid(Span<byte> span, Guid value)
    {
        if (!value.TryWriteBytes(span, bigEndian: true, out _))
        {
            throw new ArgumentException("Span too small for a Guid.", nameof(span));
        }
    }

    public static Guid ReadGuid(ReadOnlySpan<byte> span) => new(span[..16], bigEndian: true);

    public static BsonBinaryData Binary(byte[] bytes) => new(bytes, BsonBinarySubType.Binary);

    public static BsonValue Uuid(Guid value) => new BsonBinaryData(value, GuidRepresentation.Standard);

    public static Guid AsGuid(BsonValue value) => value.AsBsonBinaryData.ToGuid(GuidRepresentation.Standard);

    /// <summary>Blob baytlarını sürücüye verir: dizinin tamamıysa kopyalamadan.</summary>
    public static byte[] Bytes(ReadOnlyMemory<byte> data) =>
        MemoryMarshal.TryGetArray(data, out var segment) && segment.Array is { } array && segment.Offset == 0 && segment.Count == array.Length
            ? array
            : data.ToArray();

    /// <summary>Blob: <c>{f: (codec &lt;&lt; 16) | sürüm, d: baytlar}</c>.</summary>
    public static BsonDocument Blob(Blob blob) => new()
    {
        { "f", (blob.Format.Codec << 16) | blob.Format.Version },
        { "d", Binary(Bytes(blob.Data)) },
    };

    public static Blob AsBlob(BsonValue value)
    {
        var doc = value.AsBsonDocument;
        int format = doc["f"].AsInt32;
        return new Blob(doc["d"].AsBsonBinaryData.Bytes, new BlobFormat((byte)(format >> 16), (ushort)(format & 0xFFFF)));
    }

    /// <summary>
    /// Harita anahtarını alan adına çevirir. Alan adında <c>.</c> yol ayırıcıdır ve baştaki <c>$</c> işleç sayılır;
    /// alarm anahtarları kullanıcı metni (timer ID) olabildiği için <c>%</c>, <c>.</c> ve <c>$</c> yüzde kodlanır.
    /// </summary>
    public static string Field(string key)
    {
        if (key.AsSpan().IndexOfAny('%', '.', '$') < 0 && key.IndexOf('\0', StringComparison.Ordinal) < 0)
        {
            return key;
        }
        var sb = new StringBuilder(key.Length + 8);
        foreach (char c in key)
        {
            _ = c switch
            {
                '%' => sb.Append("%25"),
                '.' => sb.Append("%2E"),
                '$' => sb.Append("%24"),
                '\0' => sb.Append("%00"),
                _ => sb.Append(c),
            };
        }
        return sb.ToString();
    }

    public static string Unfield(string field)
    {
        if (field.IndexOf('%', StringComparison.Ordinal) < 0)
        {
            return field;
        }
        var sb = new StringBuilder(field.Length);
        for (int i = 0; i < field.Length; i++)
        {
            if (field[i] == '%' && i + 2 < field.Length)
            {
                sb.Append((char)Convert.ToInt32(field.Substring(i + 1, 2), 16));
                i += 2;
            }
            else
            {
                sb.Append(field[i]);
            }
        }
        return sb.ToString();
    }

    public static string Field(long key) => key.ToString(System.Globalization.CultureInfo.InvariantCulture);

    public static long UnfieldLong(string field) => long.Parse(field, System.Globalization.CultureInfo.InvariantCulture);
}
