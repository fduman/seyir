using Google.Protobuf;
using Google.Protobuf.Reflection;
using Google.Protobuf.WellKnownTypes;
using Seyir.Core.Flows;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Common.V1;

namespace Seyir.Core.Tests;

/// <summary>
/// Run bilgisinin kaydı: değişen alanlar önce, nadiren değişenler sonda (<see cref="FlowCodec.EncodeInfo"/>). Okuyan
/// farkı görmez; yalnızca değişen alanlar değişince kaydın sonu aynı kalır (PostgreSQL WAL'ında yazılmaz).
/// </summary>
public sealed class FlowInfoEncodingTests
{
    private static FlowInfo Sample()
    {
        var info = new FlowInfo
        {
            RealmId = Guid.CreateVersion7().ToString("N"),
            FlowId = "order-42",
            RunId = Guid.CreateVersion7().ToString(),
            WorkflowType = "OrderWorkflow",
            TaskQueue = "orders",
            RunTimeout = Duration.FromTimeSpan(TimeSpan.FromHours(1)),
            StartTime = Timestamp.FromDateTimeOffset(DateTimeOffset.UnixEpoch.AddDays(1)),
            Status = 1,
            CreateRequestId = "req-1",
            JournalTreeId = ByteString.CopyFrom(Guid.CreateVersion7().ToByteArray()),
            JournalBranchId = ByteString.CopyFrom(Guid.CreateVersion7().ToByteArray()),
            LastJournalNodeId = 7,
            LastJournalTxnId = 9,
            Turn = new TurnInfo { ScheduledEventId = 5 },
            WaitReasons = 3,
            Attempt = 2,
            Memo = new Memo { Fields = { ["k"] = new Payload { Data = ByteString.CopyFromUtf8("v") } } },
            RetryPolicy = new RetryPolicy { MaximumAttempts = 3 },
            ParentFlowId = "parent",
            ParentInitiatedEventId = 11,
            StickyTaskQueue = "sticky-1",
            StateTransitionCount = 4,
            OriginalRunId = "orig",
        };
        info.SignalRequestIds.Add("s-1");
        info.JournalAncestors.Add(new JournalAncestor());
        return info;
    }

    [Fact]
    public void Encoded_info_reads_back_unchanged_and_leaves_the_source_intact()
    {
        var info = Sample();
        var before = info.Clone();

        var decoded = FlowCodec.Decode(FlowCodec.EncodeInfo(info), FlowInfo.Parser);

        Assert.Equal(before, decoded);
        Assert.Equal(before, info);
        Assert.Equal(info.CalculateSize(), FlowCodec.EncodeInfo(info).Data.Length);
    }

    [Fact]
    public void Unknown_fields_survive()
    {
        // Daha yeni bir sürümün yazdığı alan (999): eski sürüm onu kaybetmeden yeniden yazar.
        var extra = new byte[] { 0xB8, 0x3E, 0x05 }; // alan 999, varint 5
        var info = FlowInfo.Parser.ParseFrom(Sample().ToByteArray().Concat(extra).ToArray());

        var encoded = FlowCodec.EncodeInfo(info).Data.ToArray();

        Assert.Equal(info.ToByteArray().Length, encoded.Length);
        Assert.Equal(info, FlowInfo.Parser.ParseFrom(encoded));
    }

    [Fact]
    public void Every_field_round_trips_and_stable_fields_come_last()
    {
        // Bütün alanlar varsayılan dışı değerle (ileride eklenen alanlar da kendiliğinden kapsanır).
        var info = new FlowInfo();
        foreach (var f in FlowInfo.Descriptor.Fields.InDeclarationOrder())
        {
            Fill(info, f);
        }
        var bytes = FlowCodec.EncodeInfo(info).Data.ToArray();

        Assert.Equal(info, FlowInfo.Parser.ParseFrom(bytes));
        Assert.Equal(info.CalculateSize(), bytes.Length);
        var order = TopLevelFieldNumbers(bytes);
        int firstStable = order.FindIndex(n => FlowCodec.StableInfoFieldNumbers.Contains(n));
        Assert.True(firstStable > 0);
        Assert.All(order.Skip(firstStable), n => Assert.Contains(n, FlowCodec.StableInfoFieldNumbers));
        Assert.Equal(FlowCodec.StableInfoFieldNumbers.Order(), order.Skip(firstStable).Distinct().Order());
    }

    [Fact]
    public void Changing_fields_keep_the_stable_tail_identical()
    {
        var info = Sample();
        var stableOnly = new FlowInfo();
        foreach (int n in FlowCodec.StableInfoFieldNumbers)
        {
            var f = FlowInfo.Descriptor.FindFieldByNumber(n);
            if (!f.HasPresence || f.Accessor.HasValue(info))
            {
                f.Accessor.SetValue(stableOnly, f.Accessor.GetValue(info));
            }
        }
        var first = FlowCodec.EncodeInfo(info).Data.ToArray();

        info.Turn = new TurnInfo { ScheduledEventId = 12, StartedEventId = 13 };
        info.StateTransitionCount++;
        info.LastJournalNodeId = 20;
        info.WaitReasons = 0;
        info.SignalRequestIds.Add("s-2");
        var second = FlowCodec.EncodeInfo(info).Data.ToArray();

        int tail = stableOnly.CalculateSize();
        Assert.True(tail > first.Length / 2, $"kararlı kısım {tail} / {first.Length} bayt");
        Assert.Equal(first[^tail..], second[^tail..]);
        Assert.Equal(stableOnly.ToByteArray(), second[^tail..]);
    }

    private static void Fill(IMessage message, FieldDescriptor f)
    {
        if (f.IsMap)
        {
            var entry = f.MessageType;
            var map = (System.Collections.IDictionary)f.Accessor.GetValue(message);
            map[Value(entry.FindFieldByNumber(1))] = Value(entry.FindFieldByNumber(2));
        }
        else if (f.IsRepeated)
        {
            ((System.Collections.IList)f.Accessor.GetValue(message)).Add(Value(f));
        }
        else
        {
            f.Accessor.SetValue(message, Value(f));
        }
    }

    private static object Value(FieldDescriptor f) => f.FieldType switch
    {
        FieldType.String => "x" + f.FieldNumber,
        FieldType.Bytes => ByteString.CopyFrom((byte)f.FieldNumber, 1),
        FieldType.Bool => true,
        FieldType.Int32 or FieldType.SInt32 or FieldType.SFixed32 => f.FieldNumber,
        FieldType.Int64 or FieldType.SInt64 or FieldType.SFixed64 => (long)f.FieldNumber,
        FieldType.UInt32 or FieldType.Fixed32 => (uint)f.FieldNumber,
        FieldType.UInt64 or FieldType.Fixed64 => (ulong)f.FieldNumber,
        FieldType.Double => 1.5d,
        FieldType.Float => 1.5f,
        FieldType.Enum => f.EnumType.Values.Count > 1 ? f.EnumType.Values[1].Number : 0,
        FieldType.Message => f.MessageType.Parser.ParseFrom([]),
        _ => throw new NotSupportedException(f.FieldType.ToString()),
    };

    private static List<int> TopLevelFieldNumbers(byte[] bytes)
    {
        var numbers = new List<int>();
        var input = new CodedInputStream(bytes);
        uint tag;
        while ((tag = input.ReadTag()) != 0)
        {
            numbers.Add(WireFormat.GetTagFieldNumber(tag));
            input.SkipLastField();
        }
        return numbers;
    }
}
