using Seyir.Core.Queues;
using Seyir.Protocol.Node;
using Seyir.Protocol.Persistence;

namespace Seyir.Architecture.Tests;

/// <summary>
/// Her kayıt türü (alarm, dispatch ve teslim oneof dalları, bağlantı türleri) <see cref="RecordFormats"/> tablosunda
/// olmalı: yeni tür eklenince gereken küme biçim düzeyi bilinçli olarak seçilsin (karışık sürümlü kümede eski düğüm onu
/// tanımaz). Tablo bilinmeyen tür de içermemeli.
/// </summary>
public sealed class RecordFormatTests
{
    [Fact]
    public void Every_alarm_kind_has_a_format_level() =>
        AssertCovers(RecordFormats.Alarms.Keys, Kinds<AlarmRecord.WorkOneofCase>(), "AlarmRecord.work");

    [Fact]
    public void Every_dispatch_kind_has_a_format_level() =>
        AssertCovers(RecordFormats.Dispatches.Keys, Kinds<DispatchRecord.WorkOneofCase>(), "DispatchRecord.work");

    [Fact]
    public void Every_outbound_kind_has_a_format_level() =>
        AssertCovers(RecordFormats.Outbounds.Keys, Kinds<OutboundRecord.WorkOneofCase>(), "OutboundRecord.work");

    [Fact]
    public void Every_delivery_kind_has_a_format_level() =>
        AssertCovers(RecordFormats.Deliveries.Keys, Kinds<Delivery.WorkOneofCase>(), "Delivery.work");

    [Fact]
    public void Every_link_kind_has_a_format_level() =>
        AssertCovers(RecordFormats.Links.Keys, Enum.GetValues<LinkKind>().Where(k => k != LinkKind.Unspecified), "LinkKind");

    [Fact]
    public void Format_levels_are_not_negative() =>
        Assert.All(AllLevels(), level => Assert.True(level >= 0));

    /// <summary>
    /// Kapılı her düzey, bütün depoların da (PostgreSQL, SQLite ve MongoDB, aynı sürüm numarasıyla) bir contract adımıdır: aksi halde
    /// düzey hiç yükselmez ve özellik sonsuza dek kapalı kalır (ya da yalnızca bir depoda açılır).
    /// </summary>
    [Fact]
    public void Every_gated_level_is_a_contract_step_in_every_store()
    {
        foreach (var (store, steps) in new[] { ("PostgreSQL", Persistence.Postgres.PostgresSchema.Steps), ("SQLite", Persistence.Sqlite.SqliteSchema.Steps), ("MongoDB", Persistence.Mongo.MongoSchema.Steps) })
        {
            var contracts = steps.Where(s => s.Phase == Persistence.MigrationPhase.Contract).Select(s => s.Version).ToHashSet();
            foreach (int level in AllLevels().Where(l => l != RecordFormats.Ungated).Distinct())
            {
                Assert.True(contracts.Contains(level), $"{store}: düzey {level} için contract adımı yok.");
            }
        }
    }

    private static IEnumerable<int> AllLevels() =>
        RecordFormats.Alarms.Values.Concat(RecordFormats.Dispatches.Values).Concat(RecordFormats.Links.Values)
            .Concat(RecordFormats.Deliveries.Values).Concat(RecordFormats.FlowKinds.Values)
            .Concat(RecordFormats.Outbounds.Values);

    /// <summary>Oneof enum'unun "dal yok" (None = 0) dışındaki değerleri.</summary>
    private static IEnumerable<T> Kinds<T>() where T : struct, Enum =>
        Enum.GetValues<T>().Where(k => Convert.ToInt32(k, System.Globalization.CultureInfo.InvariantCulture) != 0);

    private static void AssertCovers<T>(IEnumerable<T> tableKinds, IEnumerable<T> knownKinds, string what) where T : struct, Enum
    {
        var (table, kinds) = (tableKinds.ToList(), knownKinds.ToList());
        var missing = kinds.Except(table).ToList();
        var extra = table.Except(kinds).ToList();
        Assert.True(missing.Count == 0, $"{what}: RecordFormats'ta düzeyi olmayan türler: {string.Join(", ", missing)}. " +
            "Yeni tür bütün düğümler tanımadan yazılmamalıysa boş bir contract adımı ekleyip düzeyini onun sürümü yapın.");
        Assert.True(extra.Count == 0, $"{what}: RecordFormats'ta tanımsız türler: {string.Join(", ", extra)}.");
    }
}
