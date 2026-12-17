using Google.Protobuf;

namespace Seyir.Core.Flows;

/// <summary>
/// Makinenin bellekte kabaca ne kadar tuttuğu (flow önbelleğinin bayt sınırı için). Tam ölçü değildir: protobuf boyutu
/// üzerine nesne ve sözlük payı eklenir; büyük payload'larda (asıl sorun) payload baskındır ve tahmin gerçeğe yakındır.
/// </summary>
public sealed partial class FlowMachine
{
    /// <summary>Parçasız bir makinenin ve önbellek kaydının payı (nesneler, sözlükler, kilit).</summary>
    internal const int BaseRetainedBytes = 2_048;

    /// <summary>Bir parçanın (step, timer, bağlantı, olay ...) protobuf boyutu dışındaki payı.</summary>
    internal const int PartRetainedBytes = 512;

    /// <summary>Parça sayısı: <see cref="EstimateRetainedBytes"/> bunların hepsini gezer.</summary>
    internal int PartCount => _steps.Count + _alarms.Count + _links.Count + _inbox.Count + (_nexus?.Count ?? 0) + (_callbacks?.Count ?? 0);

    /// <summary>Makinenin tuttuğu belleğin tahmini; bütün parçaları gezer, ayırma yapmaz.</summary>
    internal long EstimateRetainedBytes()
    {
        // FlowInfo küçük dizelerden ve iç mesajlardan oluşur: bellekte protobuf boyutunun birkaç katıdır.
        long bytes = BaseRetainedBytes + 2L * Info.CalculateSize() + (long)PartRetainedBytes * PartCount;
        foreach (var (_, step) in _steps)
        {
            bytes += step.CalculateSize();
        }
        foreach (var (_, alarm) in _alarms)
        {
            bytes += alarm.CalculateSize();
        }
        foreach (var (_, link) in _links)
        {
            bytes += link.CalculateSize();
        }
        foreach (var e in _inbox)
        {
            bytes += e.CalculateSize();
        }
        if (_nexus is not null)
        {
            foreach (var (_, operation) in _nexus)
            {
                bytes += operation.CalculateSize();
            }
        }
        if (_callbacks is not null)
        {
            foreach (var (_, callback) in _callbacks)
            {
                bytes += callback.CalculateSize();
            }
        }
        return bytes;
    }
}
