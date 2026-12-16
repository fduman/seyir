using System.Collections.Concurrent;
using Temporalio.Api.History.V1;

namespace Seyir.Core.Flows;

/// <summary>
/// Bir işlemin kalıcı yazıya girecek değişiklikleri (yeni olaylar, gelen kutusu eklemeleri, step/alarm/link
/// upsert ve silmeleri, kuyruk görevleri) ve metrik gözlemleri. Bunlar yalnızca işlem ile <see cref="TakeChanges"/> /
/// <see cref="TakeObservations"/> arasında doludur; önbellekte boşta bekleyen binlerce makinenin her biri bu
/// koleksiyonları ayrı ayrı tutsaydı flow başına ≈ 800 bayt boşa giderdi (2026-12-09 gcdump ölçümü). Bu yüzden
/// süreç genelindeki bir havuzdan ilk yazışta alınır, boşalınca geri verilir.
/// Okuma yalnızca <see cref="PendingView"/> ile yapılır (havuzdan almaz); yazma <see cref="Pending"/> ile.
/// Makineye flow kilidi altında tek iş parçacığı dokunur; havuzun kendisi eşzamanlıdır.
/// </summary>
public sealed partial class FlowMachine
{
    private PendingChanges? _pending;

    /// <summary>Yazmak için: yoksa havuzdan alınır.</summary>
    private PendingChanges Pending => _pending ??= PendingChanges.Rent();

    /// <summary>Okumak için: yoksa paylaşılan boş örnek. Bunun üzerinden asla değiştirilmez.</summary>
    private PendingChanges PendingView => _pending ?? PendingChanges.Empty;

    /// <summary>Bütün değişiklikler ve gözlemler alındıysa koleksiyonlar havuza döner.</summary>
    private void ReleasePendingIfEmpty()
    {
        if (_pending is { IsEmpty: true } pending)
        {
            _pending = null;
            PendingChanges.Return(pending);
        }
    }

    private sealed class PendingChanges
    {
        /// <summary>Havuzda tutulan en çok örnek (eşzamanlı işlem sayısı kadarı yeter).</summary>
        private const int MaxPooled = 256;

        /// <summary>Bundan büyümüş koleksiyonlar havuza girmez (büyük bir işlemin belleği havuzda kalmasın).</summary>
        private const int MaxPooledCapacity = 256;

        private static readonly ConcurrentQueue<PendingChanges> Pool = new();
        private static int _pooled;

        public static readonly PendingChanges Empty = new();

        public List<HistoryEvent> NewEvents { get; } = [];
        public List<HistoryEvent> NewInbox { get; } = [];
        public HashSet<long> UpsertSteps { get; } = [];
        public HashSet<long> DeleteSteps { get; } = [];
        public HashSet<string> UpsertAlarms { get; } = [];
        public HashSet<string> DeleteAlarms { get; } = [];
        public HashSet<long> UpsertLinks { get; } = [];
        public HashSet<long> DeleteLinks { get; } = [];
        public HashSet<long> UpsertNexus { get; } = [];
        public HashSet<long> DeleteNexus { get; } = [];
        public HashSet<long> UpsertCallbacks { get; } = [];
        public List<PendingTask> Tasks { get; } = [];
        public List<FlowObservation> Observations { get; } = [];

        /// <summary>Kalıcı yazıya girecek bir değişiklik var (gözlemler sayılmaz).</summary>
        public bool HasChanges => NewEvents.Count > 0 || NewInbox.Count > 0 || UpsertSteps.Count > 0 || DeleteSteps.Count > 0
            || UpsertAlarms.Count > 0 || DeleteAlarms.Count > 0 || UpsertLinks.Count > 0 || DeleteLinks.Count > 0 || Tasks.Count > 0
            || UpsertNexus.Count > 0 || DeleteNexus.Count > 0 || UpsertCallbacks.Count > 0;

        public bool IsEmpty => !HasChanges && Observations.Count == 0;

        public static PendingChanges Rent()
        {
            if (Pool.TryDequeue(out var pending))
            {
                Interlocked.Decrement(ref _pooled);
                return pending;
            }
            return new PendingChanges();
        }

        public static void Return(PendingChanges pending)
        {
            if (pending.TooLarge())
            {
                return;
            }
            if (Interlocked.Increment(ref _pooled) > MaxPooled)
            {
                Interlocked.Decrement(ref _pooled);
                return;
            }
            Pool.Enqueue(pending);
        }

        /// <summary>Boş ama büyümüş koleksiyonlar (Clear kapasiteyi küçültmez).</summary>
        private bool TooLarge() => NewEvents.Capacity > MaxPooledCapacity || NewInbox.Capacity > MaxPooledCapacity
            || Tasks.Capacity > MaxPooledCapacity || Observations.Capacity > MaxPooledCapacity
            || UpsertSteps.EnsureCapacity(0) > MaxPooledCapacity || DeleteSteps.EnsureCapacity(0) > MaxPooledCapacity
            || UpsertAlarms.EnsureCapacity(0) > MaxPooledCapacity || DeleteAlarms.EnsureCapacity(0) > MaxPooledCapacity
            || UpsertLinks.EnsureCapacity(0) > MaxPooledCapacity || DeleteLinks.EnsureCapacity(0) > MaxPooledCapacity
            || UpsertNexus.EnsureCapacity(0) > MaxPooledCapacity || DeleteNexus.EnsureCapacity(0) > MaxPooledCapacity
            || UpsertCallbacks.EnsureCapacity(0) > MaxPooledCapacity;
    }
}
