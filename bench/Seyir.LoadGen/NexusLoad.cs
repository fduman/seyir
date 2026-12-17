using NexusRpc;
using NexusRpc.Handlers;
using Temporalio.Client;
using Temporalio.Nexus;
using Temporalio.Workflows;

namespace Seyir.LoadGen;

#pragma warning disable CA1822 // Temporal workflow ve Nexus handler metotları örnek üyesi olmalı

/// <summary>Nexus senaryolarının servisi: hemen dönen ve arkasında workflow çalışan işlem.</summary>
[NexusService]
public interface ILoadNexus
{
    [NexusOperation("echo")]
    byte[] Echo(byte[] payload);

    [NexusOperation("run")]
    byte[] Run(NexusLoadInput input);
}

/// <param name="Id">Handler'ın başlatacağı workflow'un kimliği; yeniden denenen çağrı aynı workflow'u bulur.</param>
public sealed record NexusLoadInput(string Id, byte[] Payload, string? Namespace);

[NexusServiceHandler(typeof(ILoadNexus))]
public sealed class LoadNexusHandler
{
    [NexusOperationHandler]
    public IOperationHandler<byte[], byte[]> Echo() => OperationHandler.Sync<byte[], byte[]>((_, payload) => payload);

    [NexusOperationHandler]
    public IOperationHandler<NexusLoadInput, byte[]> Run() => WorkflowRunOperationHandler.FromHandleFactory<NexusLoadInput, byte[]>((context, input) =>
    {
        var start = new LoadInput(input.Payload, Namespace: input.Namespace);
        return context.StartWorkflowAsync((NexusBackingWorkflow w) => w.RunAsync(start), new() { Id = input.Id });
    });
}

/// <summary>Eşzamansız işlemin arkasındaki workflow: girdisini döner.</summary>
[Workflow]
public class NexusBackingWorkflow
{
    [WorkflowRun]
    public Task<byte[]> RunAsync(LoadInput input)
    {
        NamespaceMarker.CheckWorkflow(input);
        return Task.FromResult(input.Payload);
    }
}

/// <summary>
/// nexus / nexusasync: tek bir Nexus işlemi; <see cref="LoadInput.Count"/> 1 ise eşzamansız. Çağrı
/// <see cref="LoadInput.NexusTarget"/> verilmişse o namespace'in endpoint'ine gider.
/// </summary>
[Workflow]
public class NexusWorkflow
{
    [WorkflowRun]
    public async Task<byte[]> RunAsync(LoadInput input)
    {
        NamespaceMarker.CheckWorkflow(input);
        // Namespace'ler arası çağrı: girdi ve payload handler'ın namespace'iyle işaretlenir; arkadaki workflow ve dönen
        // sonuç onunla denetlenir.
        string target = input.NexusTarget ?? Workflow.Info.Namespace;
        bool cross = target != Workflow.Info.Namespace;
        var sent = cross ? NamespaceMarker.Payload(input.Payload.Length, target) : input.Payload;
        var nexus = Workflow.CreateNexusWorkflowClient<ILoadNexus>(LoadNexus.Endpoint(target, Workflow.Info.TaskQueue));
        var payload = input.Count == 0
            ? await nexus.ExecuteNexusOperationAsync(s => s.Echo(sent))
            : await nexus.ExecuteNexusOperationAsync(s => s.Run(new NexusLoadInput(Workflow.Info.WorkflowId + "-h", sent, cross ? target : input.Namespace)));
        if (!cross)
        {
            NamespaceMarker.CheckWorkflow(NamespaceMarker.Of(payload), "nexus result");
        }
        else if (NamespaceMarker.Of(payload) is var got && got != target)
        {
            throw new Temporalio.Exceptions.ApplicationFailureException(
                $"namespace leak: nexus result of {Workflow.Info.WorkflowId} belongs to {got ?? "nobody"}, expected {target}",
                NamespaceMarker.LeakErrorType, nonRetryable: true);
        }
        return payload;
    }
}

public static class LoadNexus
{
    /// <summary>Verilen namespace'in aynı adlı task queue'suna giden endpoint; her namespace için bir tane kaydedilir.</summary>
    public static string Endpoint(string ns, string taskQueue) => $"{taskQueue}-{ns}".Replace('_', '-').Replace('.', '-');

    /// <summary>Endpoint'i kaydeder; kayıtlıysa dokunmaz.</summary>
    public static async Task RegisterAsync(ITemporalClient client, string taskQueue)
    {
        string ns = client.Options.Namespace;
        try
        {
            await client.Connection.OperatorService.CreateNexusEndpointAsync(new Temporalio.Api.OperatorService.V1.CreateNexusEndpointRequest
            {
                Spec = new()
                {
                    Name = Endpoint(ns, taskQueue),
                    Target = new() { Worker = new() { Namespace = ns, TaskQueue = taskQueue } },
                },
            });
        }
        catch (Temporalio.Exceptions.RpcException e) when (e.Code == Temporalio.Exceptions.RpcException.StatusCode.AlreadyExists)
        {
        }
    }
}
