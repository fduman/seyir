using System.Globalization;
using Google.Protobuf.WellKnownTypes;
using Grpc.Core;
using Seyir.Core;
using Seyir.Core.Ports;
using Seyir.Features.Node;
using Seyir.Protocol.Admin;
using Seyir.Protocol.Node;

namespace Seyir.Features.WorkflowApi;

/// <summary>
/// Seyir yönetim servisi (Temporal: adminservice DescribeCluster). Workflow kuralları dışında yalnızca okur; küme görüntüsünü <see cref="ClusterDescriber"/>
/// (cevabı kısa süre paylaşır), task queue teşhisini <see cref="Diagnostics.TaskQueueDiagnostics"/>, workflow teşhisini
/// <see cref="Diagnostics.WorkflowDiagnostics"/>, küme darboğaz analizini <see cref="Diagnostics.ClusterDiagnostics"/>, schedule
/// önizlemesini <see cref="Diagnostics.SchedulePreview"/> yapar.
/// </summary>
/// <remarks>SDK portunda kimlik doğrulamasız sunulur (Temporal'ın frontend'deki küme bilgisi gibi). Workflow kurallarını yazmak da aynı
/// porttaki sonlandırma ve silme RPC'lerinden fazla yetki vermez.</remarks>
public sealed partial class AdminServiceEndpoint(ClusterDescriber describer, Diagnostics.TaskQueueDiagnostics taskQueues, Diagnostics.WorkflowDiagnostics workflows,
    Diagnostics.ClusterDiagnostics cluster, Diagnostics.DiagnosticsLimits limits, Diagnostics.SchedulePreview schedules, SeyirNode node)
    : AdminService.AdminServiceBase
{
    // Teşhis RPC'leri sınır içinde çalışır ve aynı sorunun cevabı birkaç saniye paylaşılır (DiagnosticsLimits): kimlik
    // doğrulamasız portta birkaç sekme ya da istemci veritabanını ve diğer düğümleri katlanan işle yormasın.

    public override async Task<AnalyzeClusterResponse> AnalyzeCluster(AnalyzeClusterRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        var full = await limits.Cluster.GetAsync("", () => limits.RunSharedAsync(ct => cluster.AnalyzeAsync(ct)), context.CancellationToken);
        if (request.MaxSamples <= 0 || full.Nodes.All(n => n.Samples.Count <= request.MaxSamples))
        {
            return full;
        }
        var trimmed = full.Clone(); // paylaşılan cevap değiştirilmez
        foreach (var member in trimmed.Nodes.Where(n => n.Samples.Count > request.MaxSamples))
        {
            var keep = member.Samples.Skip(member.Samples.Count - request.MaxSamples).ToList();
            member.Samples.Clear();
            member.Samples.AddRange(keep);
        }
        return trimmed;
    }

    /// <remarks>
    /// Paylaşılan iş ilk çağıranın bağlamıyla (iletim, süre) çalışır; o çağıran vazgeçerse iş iptal olur ve bekleyen diğerleri
    /// de hata alır (arayüz bir sonraki yenilemede yeniden sorar).
    /// </remarks>
    public override Task<DiagnoseWorkflowResponse> DiagnoseWorkflow(DiagnoseWorkflowRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        string key = $"{request.Namespace}\n{request.WorkflowId}\n{request.RunId}";
        return limits.Workflows.GetAsync(key, () => limits.RunAsync(() => workflows.DiagnoseAsync(request, context)), context.CancellationToken);
    }

    public override Task<DiagnoseTaskQueueResponse> DiagnoseTaskQueue(DiagnoseTaskQueueRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        string key = $"{request.Namespace}\n{request.TaskQueue}";
        return limits.TaskQueues.GetAsync(key,
            () => limits.RunSharedAsync(ct => taskQueues.DiagnoseAsync(request.Namespace, request.TaskQueue, ct)), context.CancellationToken);
    }

    /// <summary>Formdaki schedule önizlemesi; yalnızca hesaplar (teşhislerle aynı eşzamanlılık sınırı).</summary>
    public override Task<PreviewScheduleResponse> PreviewSchedule(PreviewScheduleRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(context);
        return limits.RunAsync(() => schedules.PreviewAsync(request, context.CancellationToken));
    }

    public override async Task<DescribeClusterResponse> DescribeCluster(DescribeClusterRequest request, ServerCallContext context)
    {
        ArgumentNullException.ThrowIfNull(context);
        try
        {
            return await describer.DescribeAsync(context.CancellationToken);
        }
        catch (OperationCanceledException) when (!context.CancellationToken.IsCancellationRequested)
        {
            throw new RpcException(new Status(StatusCode.Unavailable, "Cluster view timed out; retry."));
        }
    }
}

/// <summary>
/// Kümenin yönetim görüntüsü: üyelik kayıtları veritabanından, her düğümün tuttuğu cell'ler o düğüme iç porttan
/// sorularak (<c>DescribeNode</c>), halka bu düğümün görüntüsünden. Ulaşılamayan üye görüntüyü başarısız kılmaz.
/// Kimlik doğrulamasız bir çağrının her seferinde bütün üyelere sorması istenmez: aynı anda gelen çağrılar tek işi
/// paylaşır, biten görüntü <see cref="CacheFor"/> boyunca yeniden kullanılır ve aynı anda en çok
/// <see cref="MaxParallelPeers"/> üyeye sorulur.
/// </summary>
public sealed class ClusterDescriber(SeyirNode node, PeerClients peers, IMembershipStore members, ClusterFormat format, TimeProvider? time = null)
    : IDisposable
{
    /// <summary>Bir üyeye sorulan durumun süre sınırı: duran bir düğüm bütün görüntüyü bekletmesin.</summary>
    private static readonly TimeSpan PeerTimeout = TimeSpan.FromSeconds(3);

    /// <summary>Bütün görüntünün süre sınırı (çağıranın iptalinden bağımsız: iş başka çağıranlarla paylaşılır).</summary>
    private static readonly TimeSpan BuildTimeout = TimeSpan.FromSeconds(30);

    public static readonly TimeSpan CacheFor = TimeSpan.FromSeconds(1);

    public const int MaxParallelPeers = 16;

    private readonly TimeProvider _time = time ?? TimeProvider.System;
    private readonly Lock _lock = new();
    private readonly SemaphoreSlim _peerSlots = new(MaxParallelPeers);
    private Task<DescribeClusterResponse>? _last;
    private long _lastAt;

    public Task<DescribeClusterResponse> DescribeAsync(CancellationToken ct)
    {
        Task<DescribeClusterResponse> task;
        lock (_lock)
        {
            if (_last is { } last && (!last.IsCompleted || (last.IsCompletedSuccessfully && _time.GetElapsedTime(_lastAt) < CacheFor)))
            {
                task = last;
            }
            else
            {
                task = Task.Run(BuildAsync, CancellationToken.None);
                (_last, _lastAt) = (task, _time.GetTimestamp());
            }
        }
        return task.WaitAsync(ct);
    }

    private async Task<DescribeClusterResponse> BuildAsync()
    {
        // Paylaşılan iş: ilk çağıranın trace'ine bağlanmasın (span'ları o RPC bittikten sonra da sürebilir).
        System.Diagnostics.Activity.Current = null;
        using var timeout = new CancellationTokenSource(BuildTimeout, _time);
        var ct = timeout.Token;
        var self = node.Snapshot();
        if (!self.Ready)
        {
            throw new RpcException(new Status(StatusCode.Unavailable, "Node is not ready."));
        }
        IReadOnlyList<MemberRecord> records;
        try
        {
            records = await members.ListLiveAsync(ct);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            throw new RpcException(new Status(StatusCode.Unavailable, "Membership could not be read; retry."));
        }

        var described = await Task.WhenAll(records.Select(r => IsSelf(r, self) ? Task.FromResult(MemberOf(self)) : AskAsync(r, ct)));
        var response = new DescribeClusterResponse
        {
            AnsweredBy = self.NodeId,
            CellCount = self.CellCount,
            AppliedSchemaVersion = format.AppliedVersion,
            FormatLevel = format.Level,
            Time = Timestamp.FromDateTimeOffset(_time.GetUtcNow()),
        };
        for (int i = 0; i < records.Count; i++)
        {
            var record = records[i];
            var member = described[i];
            member.NodeId = record.NodeId;
            member.Address = record.Address;
            member.SchemaVersion = record.SchemaVersion;
            member.Listed = true;
            if (record.SessionStartTicks >= DateTime.MinValue.Ticks && record.SessionStartTicks <= DateTime.MaxValue.Ticks)
            {
                member.SessionStartTime = Timestamp.FromDateTime(new DateTime(record.SessionStartTicks, DateTimeKind.Utc));
            }
            member.HeartbeatTime = Timestamp.FromDateTimeOffset(record.HeartbeatAt);
            member.ExpireTime = Timestamp.FromDateTimeOffset(record.ExpiresAt);
            response.Members.Add(member);
        }
        if (!records.Any(r => IsSelf(r, self)))
        {
            // Bu düğümün kaydı canlı listede yok (üyelik bayat ya da yerine geçilmiş): yine de kendi durumunu göster.
            var member = MemberOf(self);
            member.NodeId = self.NodeId;
            member.Address = node.Options.Address;
            member.SchemaVersion = node.Options.SchemaVersion;
            response.Members.Add(member);
        }

        var holders = response.Members
            .SelectMany(m => m.HostedCells.Where(c => c.HasEpoch).Select(c => (c.Cell, Holder: new CellHolder { NodeId = m.NodeId, Epoch = c.Epoch, Stopping = c.Stopping })))
            .ToLookup(x => x.Cell, x => x.Holder);
        var known = response.Members
            .Where(m => m.Listed && m.Reachability == Reachability.Reachable && m.Ready)
            .Select(m => m.NodeId)
            .ToHashSet(StringComparer.Ordinal);
        for (int cell = 1; cell <= self.CellCount; cell++)
        {
            string owner = self.Ring?.OwnerOf(new CellId(cell))?.NodeId ?? "";
            var info = new CellInfo { Cell = cell, RingOwner = owner, OwnerKnown = known.Contains(owner) };
            info.Holders.AddRange(holders[cell].OrderBy(h => h.NodeId, StringComparer.Ordinal));
            response.Cells.Add(info);
        }
        return response;
    }

    /// <summary>Kayıt bu sürecin mi: ad yetmez, oturum da aynı olmalı (aynı adla yeniden başlamış bir süreç başkadır).</summary>
    private static bool IsSelf(MemberRecord record, NodeSnapshot self) => record.NodeId == self.NodeId && record.SessionId == self.SessionId;

    /// <summary>Düğümün kendi görüntüsü, iç servis biçiminde.</summary>
    public static DescribeNodeResponse ToWire(NodeSnapshot snapshot)
    {
        ArgumentNullException.ThrowIfNull(snapshot);
        var response = new DescribeNodeResponse
        {
            NodeId = snapshot.NodeId,
            SessionId = snapshot.SessionId.ToString("N", CultureInfo.InvariantCulture),
            Ready = snapshot.Ready,
            Draining = snapshot.Draining,
            MembershipFresh = snapshot.MembershipFresh,
            CellCount = snapshot.CellCount,
        };
        if (snapshot.RulesVersion is { } rules)
        {
            response.RulesVersion = rules;
        }
        foreach (var c in snapshot.Cells)
        {
            var cell = new NodeCell { Cell = c.Cell.Value, Stopping = c.Stopping };
            if (c.Epoch is { } epoch)
            {
                cell.Epoch = epoch.Value;
            }
            response.Cells.Add(cell);
        }
        return response;
    }

    /// <summary>Düğümün kendi görüntüsü, üye biçiminde (üyelik kaydının alanları boş).</summary>
    public static MemberInfo MemberOf(NodeSnapshot snapshot) => ToMember(ToWire(snapshot));

    private static MemberInfo ToMember(DescribeNodeResponse node)
    {
        var member = new MemberInfo
        {
            NodeId = node.NodeId,
            Reachability = Reachability.Reachable,
            Ready = node.Ready,
            Draining = node.Draining,
            MembershipFresh = node.MembershipFresh,
            CellCount = node.CellCount,
        };
        if (node.HasRulesVersion)
        {
            member.RulesVersion = node.RulesVersion;
        }
        foreach (var c in node.Cells)
        {
            var cell = new HostedCell { Cell = c.Cell, Stopping = c.Stopping };
            if (c.HasEpoch)
            {
                cell.Epoch = c.Epoch;
            }
            member.HostedCells.Add(cell);
        }
        return member;
    }

    private async Task<MemberInfo> AskAsync(MemberRecord record, CancellationToken ct)
    {
        await _peerSlots.WaitAsync(ct);
        try
        {
            var answer = await peers.DescribeNodeAsync(record.Address, PeerTimeout, ct);
            // Adreste başka bir süreç (yeniden başlatma, adres çakışması): onun cell'leri bu kayda yazılmasın.
            return answer.NodeId == record.NodeId && Guid.TryParse(answer.SessionId, out var session) && session == record.SessionId
                ? ToMember(answer)
                : Unreachable(Reachability.OtherProcess, $"{answer.NodeId}/{answer.SessionId}");
        }
        catch (RpcException ex) when (!ct.IsCancellationRequested && ex.StatusCode == StatusCode.Unimplemented)
        {
            return Unreachable(Reachability.Unsupported, "");
        }
        catch (RpcException ex) when (!ct.IsCancellationRequested)
        {
            return Unreachable(Reachability.Unreachable, $"{ex.StatusCode}: {ex.Status.Detail}");
        }
        catch (Exception ex) when (!ct.IsCancellationRequested && ex is not OutOfMemoryException)
        {
            // Bozuk adres, kapanan kanal, ağ hatası: bir üye bütün görüntüyü başarısız kılmasın.
            return Unreachable(Reachability.Unreachable, ex.Message);
        }
        finally
        {
            _peerSlots.Release();
        }
    }

    public void Dispose() => _peerSlots.Dispose();

    private static MemberInfo Unreachable(Reachability reachability, string detail) =>
        new() { Reachability = reachability, UnreachableDetail = detail };
}
