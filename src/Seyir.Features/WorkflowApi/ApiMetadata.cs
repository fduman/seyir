using System.Collections.Frozen;

namespace Seyir.Features.WorkflowApi;

/// <summary>Bir RPC'nin etki alanı (Temporal: <c>api.Scope</c>).</summary>
public enum ApiScope
{
    /// <summary>Tabloda yok: yetkilendirme reddeder (fail closed).</summary>
    Unknown,

    /// <summary>Tek bir namespace'e dokunur; istek mesajında namespace bulunur.</summary>
    Namespace,

    /// <summary>Bütün kümeye dokunur (Temporal'da istek mesajında namespace alanı olmaz).</summary>
    Cluster,

    /// <summary>Seyir'e özel: yalnız düğümler arası iç port (NodeService); SDK istemcisi çağıramaz.</summary>
    Internal,
}

/// <summary>Gereken erişim düzeyi (Temporal: <c>api.Access</c>; varsayılan authorizer rolle karşılaştırır).</summary>
public enum ApiAccess
{
    Unknown,
    ReadOnly,
    Write,
    Admin,
}

/// <summary>Long poll desteği (Temporal: <c>api.Polling</c>).</summary>
public enum ApiPolling
{
    Unknown,
    None,
    Capable,
    Always,
}

/// <summary>Bir RPC'nin yetkilendirme bilgisi. <see cref="AlwaysAllowed"/>: kimlik ve rol aranmaz (sağlık, GetSystemInfo).</summary>
public readonly record struct ApiMethodMetadata(ApiScope Scope, ApiAccess Access, ApiPolling Polling, bool AlwaysAllowed = false)
{
    /// <summary>Tabloda olmayan metot: reddedilir.</summary>
    public static ApiMethodMetadata Unknown => default;

    public bool IsKnown => Scope != ApiScope.Unknown;
}

/// <summary>
/// Sunucunun sunduğu her gRPC metodunun etki alanı ve erişim düzeyi, tam gRPC adıyla (<c>/paket.Servis/Metot</c>).
/// WorkflowService ve OperatorService girdileri Temporal sunucusunun <c>common/api/metadata.go</c> tablosundan birebir
/// alınmıştır; AdminService (Seyir'e özel) ve NodeService (iç) girdileri Seyir'indir. Yetkilendirme (kimlik doğrulama
/// planının T5 adımı) bu tabloya dayanacak; tabloda olmayan metot reddedilir. Şimdilik çalışma anında kullanılmaz;
/// <c>Seyir.Architecture.Tests</c> her servis metodunun burada olduğunu denetler.
/// </summary>
public static class ApiMetadata
{
    public const string WorkflowServicePrefix = "/temporal.api.workflowservice.v1.WorkflowService/";
    public const string OperatorServicePrefix = "/temporal.api.operatorservice.v1.OperatorService/";
    public const string AdminServicePrefix = "/seyir.admin.v1.AdminService/";
    public const string NodeServicePrefix = "/seyir.node.v1.NodeService/";
    public const string HealthCheck = "/grpc.health.v1.Health/Check";

    private static readonly FrozenDictionary<string, ApiMethodMetadata> Table = new Dictionary<string, ApiMethodMetadata>(StringComparer.Ordinal)
    {
        // Temporal common/api/metadata.go: workflowServiceMetadata ve operatorServiceMetadata.
        { Workflow("RegisterNamespace"), new(ApiScope.Namespace, ApiAccess.Admin, ApiPolling.None) },
        { Workflow("DescribeNamespace"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.None) },
        { Workflow("ListNamespaces"), new(ApiScope.Cluster, ApiAccess.ReadOnly, ApiPolling.None) },
        { Workflow("UpdateNamespace"), new(ApiScope.Namespace, ApiAccess.Admin, ApiPolling.None) },
        { Workflow("DeprecateNamespace"), new(ApiScope.Namespace, ApiAccess.Admin, ApiPolling.None) },
        { Workflow("StartWorkflowExecution"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("GetWorkflowExecutionHistory"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.Capable) },
        { Workflow("GetWorkflowExecutionHistoryReverse"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.None) },
        { Workflow("PollWorkflowTaskQueue"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.Always) },
        { Workflow("RespondWorkflowTaskCompleted"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("RespondWorkflowTaskFailed"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("PollActivityTaskQueue"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.Always) },
        { Workflow("RecordActivityTaskHeartbeat"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("RecordActivityTaskHeartbeatById"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("RespondActivityTaskCompleted"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("RespondActivityTaskCompletedById"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("RespondActivityTaskFailed"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("RespondActivityTaskFailedById"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("RespondActivityTaskCanceled"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("RespondActivityTaskCanceledById"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("CountActivityExecutions"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.None) },
        { Workflow("CountNexusOperationExecutions"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.None) },
        { Workflow("DeleteActivityExecution"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("DeleteNexusOperationExecution"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("DescribeActivityExecution"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.Capable) },
        { Workflow("DescribeNexusOperationExecution"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.Capable) },
        { Workflow("PollActivityExecution"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.Always) },
        { Workflow("PollNexusOperationExecution"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.Always) },
        { Workflow("ListActivityExecutions"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.None) },
        { Workflow("ListNexusOperationExecutions"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.None) },
        { Workflow("RequestCancelActivityExecution"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("RequestCancelNexusOperationExecution"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("StartActivityExecution"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("StartNexusOperationExecution"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("TerminateActivityExecution"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("TerminateNexusOperationExecution"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("PollNexusTaskQueue"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.Always) },
        { Workflow("RespondNexusTaskCompleted"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("RespondNexusTaskFailed"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("RequestCancelWorkflowExecution"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("SignalWorkflowExecution"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("SignalWithStartWorkflowExecution"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("ResetWorkflowExecution"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("TerminateWorkflowExecution"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("DeleteWorkflowExecution"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("ListOpenWorkflowExecutions"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.None) },
        { Workflow("ListClosedWorkflowExecutions"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.None) },
        { Workflow("ListWorkflowExecutions"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.None) },
        { Workflow("ListArchivedWorkflowExecutions"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.None) },
        { Workflow("ScanWorkflowExecutions"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.None) },
        { Workflow("CountWorkflowExecutions"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.None) },
        { Workflow("GetSearchAttributes"), new(ApiScope.Cluster, ApiAccess.ReadOnly, ApiPolling.None) },
        { Workflow("RespondQueryTaskCompleted"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("ResetStickyTaskQueue"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("ShutdownWorker"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("ExecuteMultiOperation"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("QueryWorkflow"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.None) },
        { Workflow("DescribeWorkflowExecution"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.None) },
        { Workflow("DescribeTaskQueue"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.None) },
        { Workflow("GetClusterInfo"), new(ApiScope.Cluster, ApiAccess.ReadOnly, ApiPolling.None) },
        { Workflow("GetSystemInfo"), new(ApiScope.Cluster, ApiAccess.ReadOnly, ApiPolling.None, AlwaysAllowed: true) },
        { Workflow("ListTaskQueuePartitions"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.None) },
        { Workflow("CreateSchedule"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("DescribeSchedule"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.None) },
        { Workflow("UpdateSchedule"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("PatchSchedule"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("ListScheduleMatchingTimes"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.None) },
        { Workflow("DeleteSchedule"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("ListSchedules"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.None) },
        { Workflow("CountSchedules"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.None) },
        { Workflow("UpdateWorkerBuildIdCompatibility"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("GetWorkerBuildIdCompatibility"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.None) },
        { Workflow("UpdateWorkerVersioningRules"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("GetWorkerVersioningRules"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.None) },
        { Workflow("GetWorkerTaskReachability"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.None) },
        { Workflow("UpdateWorkflowExecution"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("PollWorkflowExecutionUpdate"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.Always) },
        { Workflow("PollWorkflowExecutionTimeSkipping"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.Always) },
        { Workflow("StartBatchOperation"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("StopBatchOperation"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("DescribeBatchOperation"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.None) },
        { Workflow("ListBatchOperations"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.None) },
        { Workflow("UpdateActivityOptions"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("PauseActivity"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("UnpauseActivity"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("ResetActivity"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("UpdateActivityExecutionOptions"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("PauseActivityExecution"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("UnpauseActivityExecution"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("ResetActivityExecution"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("UpdateWorkflowExecutionOptions"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("DescribeDeployment"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.None) },
        { Workflow("ListDeployments"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.None) },
        { Workflow("GetDeploymentReachability"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.None) },
        { Workflow("GetCurrentDeployment"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.None) },
        { Workflow("SetCurrentDeployment"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("DescribeWorkerDeploymentVersion"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.None) },
        { Workflow("DescribeWorkerDeployment"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.None) },
        { Workflow("SetWorkerDeploymentCurrentVersion"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("SetWorkerDeploymentRampingVersion"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("SetWorkerDeploymentManager"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("CreateWorkerDeployment"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("DeleteWorkerDeployment"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("CreateWorkerDeploymentVersion"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("UpdateWorkerDeploymentVersionComputeConfig"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("ValidateWorkerDeploymentVersionComputeConfig"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("DeleteWorkerDeploymentVersion"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("UpdateWorkerDeploymentVersionMetadata"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("ListWorkerDeployments"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.None) },
        { Workflow("CreateWorkflowRule"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("DescribeWorkflowRule"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.None) },
        { Workflow("DeleteWorkflowRule"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("ListWorkflowRules"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.None) },
        { Workflow("TriggerWorkflowRule"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("RecordWorkerHeartbeat"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("ListWorkers"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.None) },
        { Workflow("CountWorkers"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.None) },
        { Workflow("DescribeWorker"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.None) },
        { Workflow("UpdateTaskQueueConfig"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("FetchWorkerConfig"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.None) },
        { Workflow("UpdateWorkerConfig"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("PauseWorkflowExecution"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Workflow("UnpauseWorkflowExecution"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },

        { Operator("AddSearchAttributes"), new(ApiScope.Namespace, ApiAccess.Admin, ApiPolling.None) },
        { Operator("RemoveSearchAttributes"), new(ApiScope.Namespace, ApiAccess.Admin, ApiPolling.None) },
        { Operator("ListSearchAttributes"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.None) },
        { Operator("DeleteNamespace"), new(ApiScope.Namespace, ApiAccess.Admin, ApiPolling.None) },
        { Operator("SoftDeleteNamespace"), new(ApiScope.Namespace, ApiAccess.Admin, ApiPolling.None) },
        { Operator("RestoreNamespace"), new(ApiScope.Namespace, ApiAccess.Admin, ApiPolling.None) },
        { Operator("DescribeNamespaceRestore"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.None) },
        { Operator("AddOrUpdateRemoteCluster"), new(ApiScope.Cluster, ApiAccess.Admin, ApiPolling.None) },
        { Operator("RemoveRemoteCluster"), new(ApiScope.Cluster, ApiAccess.Admin, ApiPolling.None) },
        { Operator("ListClusters"), new(ApiScope.Cluster, ApiAccess.Admin, ApiPolling.None) },
        { Operator("CreateNexusEndpoint"), new(ApiScope.Cluster, ApiAccess.Admin, ApiPolling.None) },
        { Operator("UpdateNexusEndpoint"), new(ApiScope.Cluster, ApiAccess.Admin, ApiPolling.None) },
        { Operator("DeleteNexusEndpoint"), new(ApiScope.Cluster, ApiAccess.Admin, ApiPolling.None) },
        { Operator("GetNexusEndpoint"), new(ApiScope.Cluster, ApiAccess.Admin, ApiPolling.None) },
        { Operator("ListNexusEndpoints"), new(ApiScope.Cluster, ApiAccess.Admin, ApiPolling.None) },
        // Seyir AdminService: küme görünümü küme kapsamında, tanılama ve kurallar namespace kapsamında.
        { Admin("DescribeCluster"), new(ApiScope.Cluster, ApiAccess.ReadOnly, ApiPolling.None) },
        { Admin("AnalyzeCluster"), new(ApiScope.Cluster, ApiAccess.ReadOnly, ApiPolling.None) },
        { Admin("DiagnoseTaskQueue"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.None) },
        { Admin("DiagnoseWorkflow"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.None) },
        { Admin("PreviewSchedule"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.None) },
        { Admin("ListWorkflowRules"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.None) },
        { Admin("DescribeWorkflowRule"), new(ApiScope.Namespace, ApiAccess.ReadOnly, ApiPolling.None) },
        { Admin("CreateWorkflowRule"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Admin("DeleteWorkflowRule"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },
        { Admin("ExtendWorkflowRule"), new(ApiScope.Namespace, ApiAccess.Write, ApiPolling.None) },

        // NodeService: yalnız iç port ve düğüm kimliği.
        { Node("OfferTask"), Internal },
        { Node("StartTask"), Internal },
        { Node("Deliver"), Internal },
        { Node("OfferQuery"), Internal },
        { Node("ReadQueryHistory"), Internal },
        { Node("DescribeNode"), Internal },
        { Node("DescribeLane"), Internal },
        { Node("DescribeLoad"), Internal },
        { Node("RefreshMembership"), Internal },

        // Temporal: sağlık denetimi her zaman serbest (Health/Watch değil).
        { HealthCheck, new(ApiScope.Cluster, ApiAccess.ReadOnly, ApiPolling.None, AlwaysAllowed: true) },
    }.ToFrozenDictionary(StringComparer.Ordinal);

    /// <summary>
    /// Namespace'i istekteki <c>namespace</c> alanından düz okunamayan namespace kapsamlı metotlar; yetkilendirme bunlar
    /// için ayrı çözümleyici kullanmalı. Görev jetonlu metotlar ayrıca <see cref="TaskTokenMethods"/>'ta.
    /// </summary>
    public static readonly FrozenDictionary<string, string> CustomNamespaceResolvers = new Dictionary<string, string>(StringComparer.Ordinal)
    {
        { Workflow("DescribeNamespace"), "namespace adı yerine id ile de sorulabilir (namespace_id)" },
        { Admin("ListWorkflowRules"), "boş namespace bütün namespace'lerin kurallarını listeler" },
    }.ToFrozenDictionary(StringComparer.Ordinal);

    /// <summary>
    /// İsteği görev jetonu (<c>task_token</c>) taşıyan metotlar: namespace jetondan gelir, istekteki ad jetonun realm'iyle
    /// karşılaştırılır (bkz. <c>WorkflowServiceEndpoint.ReadLiveTokenAsync</c>). Nexus metotları Seyir'de henüz yok
    /// (Unimplemented); eklenince aynı denetimden geçmeli.
    /// </summary>
    public static readonly FrozenSet<string> TaskTokenMethods = new[]
    {
        Workflow("RespondWorkflowTaskCompleted"),
        Workflow("RespondWorkflowTaskFailed"),
        Workflow("RespondActivityTaskCompleted"),
        Workflow("RespondActivityTaskFailed"),
        Workflow("RespondActivityTaskCanceled"),
        Workflow("RecordActivityTaskHeartbeat"),
        Workflow("RespondQueryTaskCompleted"),
        Workflow("RespondNexusTaskCompleted"),
        Workflow("RespondNexusTaskFailed"),
    }.ToFrozenSet(StringComparer.Ordinal);

    /// <summary>Bütün girdiler.</summary>
    public static IReadOnlyDictionary<string, ApiMethodMetadata> All => Table;

    /// <summary>Metodun bilgisi; tabloda yoksa <see cref="ApiMethodMetadata.Unknown"/> (reddedilir).</summary>
    public static ApiMethodMetadata Get(string fullMethod) =>
        fullMethod is not null && Table.TryGetValue(fullMethod, out var metadata) ? metadata : ApiMethodMetadata.Unknown;

    private static ApiMethodMetadata Internal => new(ApiScope.Internal, ApiAccess.Admin, ApiPolling.None);

    private static string Workflow(string method) => WorkflowServicePrefix + method;

    private static string Operator(string method) => OperatorServicePrefix + method;

    private static string Admin(string method) => AdminServicePrefix + method;

    private static string Node(string method) => NodeServicePrefix + method;
}
