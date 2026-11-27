using System.Security.Cryptography;
using System.Text;
using Microsoft.Extensions.Hosting;
using Seyir.Core;
using Seyir.Core.Cells;
using Seyir.Core.Flows;
using Seyir.Core.Lanes;
using Seyir.Core.Ports;
using Seyir.Core.Queues;
using Seyir.Protocol.Persistence;

namespace Seyir.Features.Node;

public sealed record SeyirNodeOptions
{
    /// <summary>Faz 1: tek düğüm, tek cell. Çok cell'li yönlendirme Faz 2'de üyelikle gelir.</summary>
    public CellId Cell { get; init; } = new(1);

    /// <summary>Long poll üst sınırı. SDK'ların istemci süresinden (≈70 sn) kısa olmalı.</summary>
    public TimeSpan LongPollTimeout { get; init; } = TimeSpan.FromSeconds(55);

    public FlowEngineOptions Engine { get; init; } = new();
    public QueueProcessorOptions Queues { get; init; } = new();
    public LaneOptions Lanes { get; init; } = new();
    public TimeProvider Time { get; init; } = TimeProvider.System;
}

/// <summary>
/// Bir Seyir düğümü (Faz 1: tek düğüm). Cell'i devralır; motoru, dispatch ve alarm işleyicilerini ve lane'leri
/// kurar. gRPC uç noktaları <see cref="ReadyAsync"/> ile hazır olmayı bekler. Cell kaybedilirse yeniden devralır.
/// </summary>
public sealed class SeyirNode(ICellLeaseStore leases, IFlowStore flows, IJournalStore journal, ICellQueueStore queue, ILaneStore laneStore,
    SeyirNodeOptions options) : BackgroundService
{
    private readonly TaskCompletionSource<Running> _ready = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private volatile Running? _running;

    public SeyirNodeOptions Options => options;

    /// <summary>Çalışan düğüm bileşenleri.</summary>
    public sealed record Running(CellContext Cell, FlowEngine Engine, LaneRegistry Lanes);

    /// <summary>Düğüm hazır olunca (cell devralınınca) döner.</summary>
    public async ValueTask<Running> ReadyAsync(CancellationToken ct) => _running ?? await _ready.Task.WaitAsync(ct);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            var cell = await CellContext.AcquireAsync(options.Cell, leases, () => FlowCodec.Encode(new CellState()),
                new CellContextOptions { Time = options.Time }, stoppingToken);
            if (cell is null)
            {
                await Task.Delay(TimeSpan.FromSeconds(1), options.Time, stoppingToken); // başka biri devraldı: sonra tekrar
                continue;
            }

            await using (cell)
            {
                var engine = new FlowEngine(cell, flows, journal, options.Engine with { Time = options.Time });
                using var lanes = new LaneRegistry(laneStore, new FlowTaskStarter(_ => engine), options.Lanes with { Time = options.Time });
                var dispatch = new DispatchProcessor(cell, queue, new LaneDispatchSink(lanes), options.Queues with { Time = options.Time });
                var alarms = new AlarmProcessor(cell, queue, new FlowAlarmHandler(engine), options.Queues with { Time = options.Time });
                engine.AfterCommit = () =>
                {
                    dispatch.Notify();
                    alarms.Notify();
                };

                var running = new Running(cell, engine, lanes);
                _running = running;
                _ready.TrySetResult(running);

                // İkisi de cell bırakılınca (IsOwned = false) ya da durdurulunca döner.
                await Task.WhenAll(dispatch.RunAsync(stoppingToken), alarms.RunAsync(stoppingToken));
                _running = null;
            }
        }
    }
}

/// <summary>
/// Realm (Temporal namespace) adları. Faz 1: realm kimliği addan türetilir (SHA-256'nın ilk 16 baytı), her ad
/// geçerlidir; kayıt, saklama süresi ve arşiv ayarları Faz 2'de realm kataloğuyla gelir.
/// </summary>
public static class RealmNames
{
    public const string Default = "default";

    public static RealmId IdOf(string name)
    {
        ArgumentException.ThrowIfNullOrEmpty(name);
        Span<byte> hash = stackalloc byte[32];
        SHA256.HashData(Encoding.UTF8.GetBytes(name), hash);
        return new RealmId(new Guid(hash[..16]));
    }
}
