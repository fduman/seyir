namespace Seyir.Core.Flows;

/// <summary>
/// Flow'un neyi beklediği; UI'daki "neden takıldı" görünümünün kaynağı. Bir flow aynı anda birden çok şey
/// bekleyebilir (ör. bir activity lane'de ve bir timer), bu yüzden bayrak kümesidir.
/// FlowState'te tutulur, catalog'da index alanı olarak yazılır.
/// </summary>
[Flags]
public enum WaitReason : ushort
{
    None = 0,
    WorkflowTaskInLane = 1 << 0,
    ActivityInLane = 1 << 1,
    Timer = 1 << 2,
    Signal = 1 << 3,
    ChildWorkflow = 1 << 4,
    RetryBackoff = 1 << 5,
    Update = 1 << 6,

    /// <summary>İlk turn bekletiliyor: başlatma gecikmesi ya da zincirdeki (continue-as-new, retry, cron) geri çekilme.</summary>
    FirstTurnBackoff = 1 << 7,

    /// <summary>Başka bir workflow'a gönderilen signal ya da iptal isteğinin teslimi ya da bir Nexus işleminin sonucu bekleniyor.</summary>
    ExternalCall = 1 << 8,

    /// <summary>
    /// Bir workflow kuralı run'ı durduruyor (Hold). Kalıcı yazılmaz (kural eklenip kalkınca run'lara yazı yapılmaz):
    /// yalnızca okurken eklenir (<see cref="FlowMachine.CurrentWaitReasons"/>).
    /// </summary>
    Held = 1 << 9,

    /// <summary>Workflow duraklatıldı (Temporal: PauseWorkflowExecution); duraklatma kalkana kadar turn ve activity dağıtılmaz.</summary>
    Paused = 1 << 10,
}
