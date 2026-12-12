using Seyir.Core.Ports;
using Temporalio.Api.Common.V1;

namespace Seyir.Core.Flows;

/// <summary>
/// Task önceliği (Temporal: <c>common/priorities</c>). <c>priority_key</c> 1 en yüksek önceliktir; 0 "verilmedi" demektir
/// ve lane'de varsayılana (orta seviye) çevrilir. <c>fairness_key</c> ve <c>fairness_weight</c> aynı öncelik içinde
/// işlerin anahtarlar arasında adil dağıtımı içindir.
/// </summary>
public static class Priorities
{
    /// <summary>Fairness anahtarının en uzun hâli (bayt; Temporal: <c>fairnessKeyMaxLength</c>).</summary>
    public const int MaxFairnessKeyBytes = 64;

    /// <summary>
    /// Alan alan birleştirme (Temporal: <c>priorities.Merge</c>): <paramref name="overrides"/>'taki dolu (sıfır olmayan)
    /// alan kazanır, boş alan <paramref name="base"/>'den gelir. Activity task'ı <c>Merge(run, activity)</c>, child
    /// <c>Merge(ebeveyn, child)</c> alır. Girdiler değiştirilmez.
    /// </summary>
    public static Priority? Merge(Priority? @base, Priority? overrides)
    {
        if (@base is null)
        {
            return overrides;
        }
        if (overrides is null)
        {
            return @base;
        }
        return new Priority
        {
            PriorityKey = overrides.PriorityKey != 0 ? overrides.PriorityKey : @base.PriorityKey,
            FairnessKey = overrides.FairnessKey.Length != 0 ? overrides.FairnessKey : @base.FairnessKey,
            FairnessWeight = overrides.FairnessWeight != 0 ? overrides.FairnessWeight : @base.FairnessWeight,
        };
    }

    /// <summary>
    /// İşin lane'deki öncelik seviyesi (subqueue; Temporal: <c>priorityKey</c> 0 ise varsayılan, seviye sayısından büyükse
    /// son seviye). 1 en yüksek öncelik.
    /// </summary>
    public static short Level(Priority? priority) => priority?.PriorityKey switch
    {
        null or <= 0 => LaneSubqueues.Default,
        > LaneSubqueues.Levels => LaneSubqueues.Levels,
        { } key => (short)key,
    };

    /// <summary>
    /// Önceliğin hata mesajı, geçerliyse null (Temporal: <c>priorities.Validate</c>; mesajlar Temporal'ınkiyle aynı).
    /// Aralık dışı (seviye sayısından büyük) anahtar hata değildir, lane'de kırpılır.
    /// </summary>
    public static string? Validate(Priority? priority)
    {
        if (priority is null)
        {
            return null;
        }
        if (priority.PriorityKey < 0)
        {
            return "priority key can't be negative";
        }
        if (System.Text.Encoding.UTF8.GetByteCount(priority.FairnessKey) > MaxFairnessKeyBytes)
        {
            return "fairness key length exceeds limit";
        }
        if (priority.FairnessWeight < 0 || float.IsNaN(priority.FairnessWeight))
        {
            return "must be greater than zero";
        }
        return null;
    }
}
