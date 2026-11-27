using Seyir.Core.Queues;

namespace Seyir.Core.Cells;

/// <summary>
/// Doğruluk kuralı 1 (okuma sınırı). Task anahtarı alınmış ama commit'i henüz bitmemiş yazıları izler.
/// Kuyruk okuyucusu <see cref="ExclusiveReadLimit"/>'i geçemez; böylece küçük ID'li bir task commit edilmeden
/// okuyucu onun ötesine geçip ack seviyesini ilerletemez.
/// Temporal karşılığı: service/history/shard/task_key_manager.go, getExclusiveReaderHighWatermark.
///
/// Bir cell içinde tek bir kilit altında kullanılır (cell context); kendi içinde kilit yoktur.
/// Bekleyen yazı sayısı küçük olduğundan sıralı küme yeterlidir; anahtarlar struct, kutulama yok.
/// </summary>
public sealed class PendingWriteTracker
{
    private readonly SortedDictionary<QueueKey, int> _pending = [];

    public int Count { get; private set; }

    /// <summary>Yazı için ayrılan en küçük anahtarı kaydeder. Commit sonucu ne olursa olsun <see cref="Complete"/> çağrılmalı.</summary>
    public void Begin(QueueKey minKey)
    {
        _pending[minKey] = _pending.TryGetValue(minKey, out int n) ? n + 1 : 1;
        Count++;
    }

    /// <summary>Yazı commit edildi ya da kesin olarak başarısız oldu.</summary>
    public void Complete(QueueKey minKey)
    {
        if (!_pending.TryGetValue(minKey, out int n))
        {
            throw new InvalidOperationException($"Pending write {minKey} was not registered.");
        }
        if (n == 1)
        {
            _pending.Remove(minKey);
        }
        else
        {
            _pending[minKey] = n - 1;
        }
        Count--;
    }

    /// <summary>
    /// Okuyucunun okuyabileceği üst sınır (hariç): bekleyen en küçük anahtar ile sıradaki ayrılacak anahtarın küçüğü.
    /// Sonucu belirsiz bir yazı Complete edilmeden önce cell kirası yenilenmelidir (geciken yazı fence'e takılır).
    /// </summary>
    public QueueKey ExclusiveReadLimit(QueueKey nextKey)
    {
        foreach (var key in _pending.Keys)
        {
            return key < nextKey ? key : nextKey;
        }
        return nextKey;
    }
}
