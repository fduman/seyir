using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.Failure.V1;

namespace Seyir.Core.Nexus;

/// <summary>Bir Nexus işlemini başlatma denemesinin sonucu; flow'a <see cref="Flows.FlowMachine.RecordNexusOutcome"/> ile yazılır.</summary>
public abstract record NexusCallOutcome
{
    private NexusCallOutcome()
    {
    }

    /// <summary>Handler işlemi çağrı içinde bitirdi (eşzamanlı işlem).</summary>
    public sealed record Completed(Payload? Result, IReadOnlyList<Link> Links) : NexusCallOutcome;

    /// <summary>Handler işlemi başlattı; sonucu ayrıca gelecek (eşzamansız işlem). <paramref name="Token"/> işlemi handler'da tanımlar.</summary>
    public sealed record Started(string Token, IReadOnlyList<Link> Links) : NexusCallOutcome;

    /// <summary>İşlem kalıcı olarak başarısız: handler'ın kendi sonucu ya da yeniden denenmeyecek bir çağrı hatası.</summary>
    public sealed record Failed(Failure Cause) : NexusCallOutcome;

    /// <summary>Handler işlemi iptal edilmiş olarak bitirdi. <paramref name="Cause"/> her zaman <see cref="CanceledFailureInfo"/> taşır.</summary>
    public sealed record Canceled(Failure Cause) : NexusCallOutcome;

    /// <summary>Çağrı yeniden denenecek. <paramref name="Jitter"/> [0, 1): geri çekilmenin sapması (makine rastgele değildir).</summary>
    public sealed record Retry(Failure Cause, double Jitter) : NexusCallOutcome;

    /// <summary>İşleme kalan süre bir çağrıya yetmiyor: verilen süre dolmuş sayılır.</summary>
    public sealed record TimedOut(TimeoutType Timeout) : NexusCallOutcome;
}
