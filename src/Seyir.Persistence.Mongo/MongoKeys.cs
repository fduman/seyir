using System.Buffers.Binary;
using System.Runtime.InteropServices;
using System.Text;
using MongoDB.Bson;
using Seyir.Core;
using Seyir.Core.Ports;
using Seyir.Core.Queues;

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

/// <summary>
/// Belge kimlikleri. Metin içeren anahtarlar (flow ID) alt belge <c>_id</c>'dir: Mongo alt belgeleri alan alan, sırayla
/// karşılaştırır, kısa olan önce gelir; böylece <c>{c, r}</c> önekiyle <c>_id</c> aralığı taranabilir. Sabit uzunluklu
/// anahtarlar (kuyruk, journal) ikilidir: Mongo ikili değerleri önce uzunluğa, sonra baytlara göre sıralar, bu yüzden
/// aralık sınırları da aynı uzunlukta üretilir.
/// </summary>
internal static class MongoIds
{
    public const int QueueKeyLength = 22;
    public const int JournalKeyLength = 52;

    public static BsonDocument Flow(CellId cell, RealmId realm, string flowId) => new()
    {
        { "c", cell.Value },
        { "r", MongoKeys.Uuid(realm.Value) },
        { "f", flowId },
    };

    public static BsonDocument Run(CellId cell, FlowRef flow) => new()
    {
        { "c", cell.Value },
        { "r", MongoKeys.Uuid(flow.Realm.Value) },
        { "f", flow.FlowId },
        { "u", MongoKeys.Uuid(flow.RunId) },
    };

    public static FlowRef AsRun(BsonValue id)
    {
        var doc = id.AsBsonDocument;
        return new FlowRef(new RealmId(MongoKeys.AsGuid(doc["r"])), doc["f"].AsString, MongoKeys.AsGuid(doc["u"]));
    }

    public static BsonDocument Input(CellId cell, FlowRef flow, long step)
    {
        var id = Run(cell, flow);
        id.Add("k", step);
        return id;
    }

    /// <summary>Bir run'ın bütün input belgeleri: <c>{c,r,f,u}</c> &lt;= _id &lt;= <c>{c,r,f,u,k: MaxKey}</c>.</summary>
    public static BsonDocument InputRange(CellId cell, FlowRef flow)
    {
        var upper = Run(cell, flow);
        upper.Add("k", BsonMaxKey.Value);
        return new BsonDocument { { "$gte", Run(cell, flow) }, { "$lte", upper } };
    }

    /// <summary>Realm'in cell'deki run'ları: <c>{c, r}</c> &lt;= _id &lt;= <c>{c, r, f: MaxKey}</c>.</summary>
    public static BsonDocument RealmRange(CellId cell, RealmId realm) => new()
    {
        { "$gte", new BsonDocument { { "c", cell.Value }, { "r", MongoKeys.Uuid(realm.Value) } } },
        { "$lte", new BsonDocument { { "c", cell.Value }, { "r", MongoKeys.Uuid(realm.Value) }, { "f", BsonMaxKey.Value } } },
    };

    /// <summary>Kuyruk anahtarı: cell(4) · tür(2) · fire_at(8) · task_no(8).</summary>
    public static byte[] Queue(CellId cell, CellQueueKind kind, QueueKey key)
    {
        var bytes = new byte[QueueKeyLength];
        MongoKeys.WriteInt32(bytes, cell.Value);
        BinaryPrimitives.WriteUInt16BigEndian(bytes.AsSpan(4), (byte)kind);
        MongoKeys.WriteInt64(bytes.AsSpan(6), key.FireAtTicks);
        MongoKeys.WriteInt64(bytes.AsSpan(14), key.TaskId);
        return bytes;
    }

    public static QueueKey AsQueueKey(ReadOnlySpan<byte> id) => new(MongoKeys.ReadInt64(id[6..]), MongoKeys.ReadInt64(id[14..]));

    /// <summary>
    /// Journal anahtarı: cell(4) · ağaç(16) · dal(16) · düğüm(8) · ~txn(8). Txn ters çevrilmiş yazılır: artan <c>_id</c>
    /// taraması düğüm artan, aynı düğümde txn AZALAN sırayı verir (<see cref="Seyir.Core.Ports.JournalChain"/>'in beklediği).
    /// </summary>
    public static byte[] Journal(CellId cell, Guid tree, Guid branch, long node, long txn)
    {
        var bytes = JournalPrefix(cell, tree, branch);
        MongoKeys.WriteInt64(bytes.AsSpan(36), node);
        MongoKeys.WriteInt64(bytes.AsSpan(44), ~txn);
        return bytes;
    }

    /// <summary>Dalın <paramref name="node"/> düğümünün en küçük anahtarı (aralık sınırı).</summary>
    public static byte[] JournalNodeStart(CellId cell, Guid tree, Guid branch, long node)
    {
        var bytes = JournalPrefix(cell, tree, branch);
        MongoKeys.WriteInt64(bytes.AsSpan(36), node);
        return bytes;
    }

    public static (long Node, long Txn) AsJournalKey(ReadOnlySpan<byte> id) => (MongoKeys.ReadInt64(id[36..]), ~MongoKeys.ReadInt64(id[44..]));

    public static Guid AsJournalTree(ReadOnlySpan<byte> id) => MongoKeys.ReadGuid(id[4..]);

    /// <summary>Ağacın bütün düğümleri: [<c>cell·ağaç·00…</c>, <c>cell·ağaç·FF…</c>].</summary>
    public static BsonDocument JournalTreeRange(CellId cell, Guid tree)
    {
        var low = new byte[JournalKeyLength];
        MongoKeys.WriteInt32(low, cell.Value);
        MongoKeys.WriteGuid(low.AsSpan(4), tree);
        var high = (byte[])low.Clone();
        high.AsSpan(20).Fill(0xFF);
        return new BsonDocument { { "$gte", MongoKeys.Binary(low) }, { "$lte", MongoKeys.Binary(high) } };
    }

    /// <summary>Cell'de <paramref name="after"/>'dan sonraki ağaçların düğümleri (yoksa cell'in başından).</summary>
    public static BsonDocument JournalTreesAfter(CellId cell, Guid? after)
    {
        var low = new byte[JournalKeyLength];
        MongoKeys.WriteInt32(low, cell.Value);
        if (after is { } tree)
        {
            MongoKeys.WriteGuid(low.AsSpan(4), tree);
            low.AsSpan(20).Fill(0xFF);
        }
        var high = new byte[JournalKeyLength];
        MongoKeys.WriteInt32(high, cell.Value + 1);
        return new BsonDocument { { after is null ? "$gte" : "$gt", MongoKeys.Binary(low) }, { "$lt", MongoKeys.Binary(high) } };
    }

    private static byte[] JournalPrefix(CellId cell, Guid tree, Guid branch)
    {
        var bytes = new byte[JournalKeyLength];
        MongoKeys.WriteInt32(bytes, cell.Value);
        MongoKeys.WriteGuid(bytes.AsSpan(4), tree);
        MongoKeys.WriteGuid(bytes.AsSpan(20), branch);
        return bytes;
    }
}
