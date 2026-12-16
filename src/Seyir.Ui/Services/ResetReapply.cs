using Temporalio.Api.Enums.V1;

namespace Seyir.Ui.Services;

/// <summary>Reset noktasından sonraki olaylardan hangilerinin yeni run'a taşınacağı (varsayılan: hepsi).</summary>
public sealed class ResetReapply
{
    public bool Signals { get; set; } = true;

    public bool Updates { get; set; } = true;

    /// <summary>Devralınan Nexus işlemlerinin sonuçları.</summary>
    public bool Nexus { get; set; } = true;

    /// <summary>İstekte hariç tutulan türler (Temporal: <c>reset_reapply_exclude_types</c>).</summary>
    public IEnumerable<ResetReapplyExcludeType> Excluded()
    {
        if (!Signals) { yield return ResetReapplyExcludeType.Signal; }
        if (!Updates) { yield return ResetReapplyExcludeType.Update; }
        if (!Nexus) { yield return ResetReapplyExcludeType.Nexus; }
    }

    /// <summary>CLI bayrakları; CLI Nexus'u tek başına seçemez (yalnızca All, Signal ve Update kabul eder).</summary>
    public string CliFlags() => (Signals, Updates, Nexus) switch
    {
        (false, false, false) => "--reapply-exclude All ",
        _ => (Signals ? "" : "--reapply-exclude Signal ") + (Updates ? "" : "--reapply-exclude Update "),
    };

    /// <summary>Seçimi CLI komutu tam karşılamıyor.</summary>
    public bool CliLacksNexus => !Nexus && (Signals || Updates);
}
