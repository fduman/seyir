namespace Seyir.Core;

/// <summary>Kiracı alanı (Temporal: Namespace).</summary>
public readonly record struct RealmId(Guid Value)
{
    public override string ToString() => Value.ToString("N");
}

/// <summary>Bir flow çalıştırmasının kimliği (Temporal: WorkflowId + RunId).</summary>
public readonly record struct FlowRef(RealmId Realm, string FlowId, Guid RunId);

/// <summary>Mantıksal bölüm (Temporal: History shard). 1'den başlar.</summary>
public readonly record struct CellId(int Value)
{
    public override string ToString() => Value.ToString(System.Globalization.CultureInfo.InvariantCulture);
}

/// <summary>
/// Cell kirasının nesli (Temporal: RangeID). Kirayı alan düğüm epoch'u bir artırır;
/// her yazı bu değeri koşul olarak taşır, eski epoch'lu yazı reddedilir.
/// </summary>
public readonly record struct Epoch(long Value) : IComparable<Epoch>
{
    public Epoch Next() => new(checked(Value + 1));
    public int CompareTo(Epoch other) => Value.CompareTo(other.Value);
    public static bool operator <(Epoch a, Epoch b) => a.Value < b.Value;
    public static bool operator >(Epoch a, Epoch b) => a.Value > b.Value;
    public static bool operator <=(Epoch a, Epoch b) => a.Value <= b.Value;
    public static bool operator >=(Epoch a, Epoch b) => a.Value >= b.Value;
}
