namespace Seyir.Core.Ports;

/// <summary>flow_part tablosundaki harita türleri. Değerler şemada saklanır; değiştirilmez.</summary>
public enum FlowPartKind : byte
{
    Step = 1,
    Alarm = 2,
    /// <summary>Başka bir flow'a yönelik, sonucu beklenen iş (dış signal, dış iptal, child). Şemada "subflow" adıyla geçer.</summary>
    Link = 3,
    /// <summary>Step'in zamanlama öznitelikleri (input), step kaydından ayrı (aynı anahtarla).</summary>
    StepInput = 4,
    /// <summary>Sonucu beklenen Nexus işlemi (zamanlama olayının kimliğiyle).</summary>
    NexusOperation = 5,
    /// <summary>Tamamlanma geri çağrısı (sırasıyla).</summary>
    Callback = 6,
}

/// <summary>Snapshot ve mutation haritalarını flow_part satırlarına çeviren ortak yardımcı (adapter'lar arası).</summary>
public static class FlowParts
{
    public static IEnumerable<(FlowPartKind Kind, string Key, Blob Data)> All(FlowSnapshot s)
    {
        ArgumentNullException.ThrowIfNull(s);
        foreach (var (k, v) in s.Steps) yield return (FlowPartKind.Step, Key(k), v);
        foreach (var (k, v) in s.StepInputs) yield return (FlowPartKind.StepInput, Key(k), v);
        foreach (var (k, v) in s.Alarms) yield return (FlowPartKind.Alarm, k, v);
        foreach (var (k, v) in s.Links) yield return (FlowPartKind.Link, Key(k), v);
        foreach (var (k, v) in s.NexusOperations) yield return (FlowPartKind.NexusOperation, Key(k), v);
        foreach (var (k, v) in s.Callbacks) yield return (FlowPartKind.Callback, Key(k), v);
    }

    public static IEnumerable<(FlowPartKind Kind, string Key, Blob Data)> Upserts(FlowMutation m)
    {
        ArgumentNullException.ThrowIfNull(m);
        foreach (var (k, v) in m.UpsertSteps) yield return (FlowPartKind.Step, Key(k), v);
        foreach (var (k, v) in m.UpsertStepInputs) yield return (FlowPartKind.StepInput, Key(k), v);
        foreach (var (k, v) in m.UpsertAlarms) yield return (FlowPartKind.Alarm, k, v);
        foreach (var (k, v) in m.UpsertLinks) yield return (FlowPartKind.Link, Key(k), v);
        foreach (var (k, v) in m.UpsertNexusOperations) yield return (FlowPartKind.NexusOperation, Key(k), v);
        foreach (var (k, v) in m.UpsertCallbacks) yield return (FlowPartKind.Callback, Key(k), v);
    }

    public static IEnumerable<(FlowPartKind Kind, string Key)> Deletes(FlowMutation m)
    {
        ArgumentNullException.ThrowIfNull(m);
        foreach (var k in m.DeleteSteps)
        {
            yield return (FlowPartKind.Step, Key(k));
            yield return (FlowPartKind.StepInput, Key(k));
        }
        foreach (var k in m.DeleteAlarms) yield return (FlowPartKind.Alarm, k);
        foreach (var k in m.DeleteLinks) yield return (FlowPartKind.Link, Key(k));
        foreach (var k in m.DeleteNexusOperations) yield return (FlowPartKind.NexusOperation, Key(k));
    }

    /// <summary>Okunan satırları snapshot haritalarına geri dağıtır.</summary>
    public static void Add(FlowPartKind kind, string key, Blob data,
        Dictionary<long, Blob> steps, Dictionary<string, Blob> alarms, Dictionary<long, Blob> links, Dictionary<long, Blob> stepInputs,
        Dictionary<long, Blob> nexusOperations, Dictionary<long, Blob> callbacks)
    {
        ArgumentNullException.ThrowIfNull(callbacks);
        ArgumentNullException.ThrowIfNull(nexusOperations);
        ArgumentNullException.ThrowIfNull(stepInputs);
        ArgumentNullException.ThrowIfNull(steps);
        ArgumentNullException.ThrowIfNull(alarms);
        ArgumentNullException.ThrowIfNull(links);
        switch (kind)
        {
            case FlowPartKind.Step: steps[long.Parse(key, System.Globalization.CultureInfo.InvariantCulture)] = data; break;
            case FlowPartKind.Alarm: alarms[key] = data; break;
            case FlowPartKind.Link: links[long.Parse(key, System.Globalization.CultureInfo.InvariantCulture)] = data; break;
            case FlowPartKind.StepInput: stepInputs[long.Parse(key, System.Globalization.CultureInfo.InvariantCulture)] = data; break;
            case FlowPartKind.NexusOperation: nexusOperations[long.Parse(key, System.Globalization.CultureInfo.InvariantCulture)] = data; break;
            case FlowPartKind.Callback: callbacks[long.Parse(key, System.Globalization.CultureInfo.InvariantCulture)] = data; break;
            default: throw new InvalidOperationException($"Unknown flow part kind {kind}.");
        }
    }

    private static string Key(long k) => k.ToString(System.Globalization.CultureInfo.InvariantCulture);
}
