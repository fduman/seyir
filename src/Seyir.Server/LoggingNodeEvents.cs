using Seyir.Core;
using Seyir.Core.Ports;
using Seyir.Core.Queues;
using Seyir.Observability;

namespace Seyir.Server;

/// <summary>Çekirdek işletim olaylarını ILogger'a (kaynak üretilmiş, allocation'sız) ve metriklere bağlar.</summary>
public sealed partial class LoggingNodeEvents(ILogger<LoggingNodeEvents> logger, SeyirMetrics metrics) : INodeEvents
{
    /// <summary>Jeton namespace uyuşmazlığı uyarısının en sık yazılma aralığı (istemci her istekte tetikleyebilir).</summary>
    private const long MismatchLogIntervalMs = 10_000;

    private long _nextMismatchLog;
    private long _suppressedMismatches;

    public void CellAcquired(CellId cell, Epoch epoch)
    {
        int id = cell.Value;
        long value = epoch.Value;
        metrics.RecordCellOwnership(id, "acquired");
        LogCellAcquired(id, value);
    }

    public void CellLost(CellId cell, Epoch epoch)
    {
        int id = cell.Value;
        long value = epoch.Value;
        metrics.RecordCellOwnership(id, "lost");
        LogCellLost(id, value);
    }

    public void CellAcquireFailed(CellId cell, Exception error)
    {
        int id = cell.Value;
        metrics.RecordCellOwnership(id, "acquire_failed");
        LogCellAcquireFailed(error, id);
    }

    public void LeaseRenewalFailed(CellId cell, Epoch epoch, Exception? error)
    {
        int id = cell.Value;
        long value = epoch.Value;
        metrics.RecordCellOwnership(id, error is null ? "renewal_fenced" : "renewal_failed");
        if (error is null)
        {
            LogLeaseFenced(id, value);
        }
        else
        {
            LogLeaseRenewalFailed(error, id, value);
        }
    }

    public void QueueProcessorFailed(CellId cell, CellQueueKind kind, int consecutiveFailures, Exception error)
    {
        string queue = QueueName(kind);
        int id = cell.Value;
        metrics.RecordProcessorError(TaskCategory(kind));
        LogProcessorFailed(error, id, queue, consecutiveFailures);
    }

    public void QueuePrepareFailed(CellId cell, CellQueueKind kind, Exception error)
    {
        metrics.RecordPrepareFailure(TaskCategory(kind));
        LogPrepareFailed(error, cell.Value, QueueName(kind));
    }

    public void TaskParked(CellId cell, CellQueueKind kind, QueueKey key, Exception error)
    {
        string queue = QueueName(kind);
        int id = cell.Value;
        metrics.RecordParkedTask(TaskCategory(kind));
        LogTaskParked(error, id, queue, key.FireAtTicks, key.TaskId);
    }

    public void MembershipChanged(string nodeId, IReadOnlyList<string> members)
    {
        metrics.RecordMembershipChange(members.Count);
        string list = string.Join(", ", members);
        LogMembershipChanged(nodeId, members.Count, list);
    }

    public void MembershipFailed(string nodeId, Exception error)
    {
        metrics.RecordMembershipFailure();
        LogMembershipFailed(error, nodeId);
    }

    public void NamespacePurgeFailed(string nodeId, Exception error) => LogNamespacePurgeFailed(error, nodeId);

    public void NamespacePurged(string name) => LogNamespacePurged(name);

    public void BatchRunnerFailed(string realmId, string jobId, Exception error) => LogBatchRunnerFailed(error, realmId, jobId);

    public void WorkflowRulesFailed(string nodeId, Exception error) => LogWorkflowRulesFailed(error, nodeId);

    public void WorkflowRuleUndecodable(string nodeId, string ruleId, string error)
    {
        metrics.RecordRuleDecodeFailure();
        LogWorkflowRuleUndecodable(nodeId, ruleId, error);
    }

    public void TaskTokenNamespaceMismatch(string method, string requestNamespace, string tokenNamespace, bool enforced)
    {
        string operation = method[(method.LastIndexOf('/') + 1)..];
        metrics.RecordTokenNamespaceMismatch(operation, enforced);
        // Örneklenmiş: aralık başına bir uyarı, arada atlananların sayısıyla.
        long now = Environment.TickCount64;
        long next = Volatile.Read(ref _nextMismatchLog);
        if (now < next || Interlocked.CompareExchange(ref _nextMismatchLog, now + MismatchLogIntervalMs, next) != next)
        {
            Interlocked.Increment(ref _suppressedMismatches);
            return;
        }
        LogTokenNamespaceMismatch(operation, requestNamespace, tokenNamespace, enforced, Interlocked.Exchange(ref _suppressedMismatches, 0));
    }

    public void JournalScavengeFailed(string nodeId, Exception error) => LogJournalScavengeFailed(error, nodeId);

    public void CellReleased(CellId cell, Epoch epoch) => LogCellReleased(cell.Value, epoch.Value);

    public void JournalTreesScavenged(string nodeId, CellId cell, int trees) => LogJournalTreesScavenged(nodeId, cell.Value, trees);

    private static string TaskCategory(CellQueueKind kind) => SeyirMetrics.TaskCategoryOf(kind);

    private static string QueueName(CellQueueKind kind) => kind switch
    {
        CellQueueKind.Dispatch => "dispatch",
        CellQueueKind.Alarm => "alarm",
        CellQueueKind.Relay => "relay",
        CellQueueKind.Catalog => "catalog",
        CellQueueKind.Outbound => "outbound",
        _ => "other",
    };

    [LoggerMessage(EventId = 1001, Level = LogLevel.Information, Message = "Cell {Cell} acquired with epoch {Epoch}.")]
    private partial void LogCellAcquired(int cell, long epoch);

    [LoggerMessage(EventId = 1002, Level = LogLevel.Warning, Message = "Cell {Cell} ownership lost (epoch {Epoch}); re-acquiring.")]
    private partial void LogCellLost(int cell, long epoch);

    [LoggerMessage(EventId = 1003, Level = LogLevel.Warning, Message = "Cell {Cell} could not be acquired; retrying with backoff.")]
    private partial void LogCellAcquireFailed(Exception error, int cell);

    [LoggerMessage(EventId = 1201, Level = LogLevel.Information, Message = "Node {NodeId} sees {Count} live members: {Members}.")]
    private partial void LogMembershipChanged(string nodeId, int count, string members);

    [LoggerMessage(EventId = 1202, Level = LogLevel.Warning, Message = "Node {NodeId} membership store operation failed; the last known ring is kept.")]
    private partial void LogMembershipFailed(Exception error, string nodeId);

    [LoggerMessage(EventId = 1004, Level = LogLevel.Warning, Message = "Cell {Cell} lease (epoch {Epoch}) was taken over by another owner; cell released.")]
    private partial void LogLeaseFenced(int cell, long epoch);

    [LoggerMessage(EventId = 1005, Level = LogLevel.Error, Message = "Cell {Cell} lease renewal (epoch {Epoch}) failed with an unresolved outcome; cell released.")]
    private partial void LogLeaseRenewalFailed(Exception error, int cell, long epoch);

    [LoggerMessage(EventId = 1101, Level = LogLevel.Warning, Message = "Cell {Cell} {Queue} queue processing failed ({Failures} in a row); retrying.")]
    private partial void LogProcessorFailed(Exception error, int cell, string queue, int failures);

    [LoggerMessage(EventId = 1301, Level = LogLevel.Warning, Message = "Node {NodeId} could not purge a deleted namespace; retrying.")]
    private partial void LogNamespacePurgeFailed(Exception error, string nodeId);

    [LoggerMessage(EventId = 1302, Level = LogLevel.Information, Message = "Deleted namespace {Namespace} purged.")]
    private partial void LogNamespacePurged(string @namespace);

    [LoggerMessage(EventId = 1304, Level = LogLevel.Information, Message = "Node {NodeId} deleted {Trees} orphan journal trees in cell {Cell}.")]
    private partial void LogJournalTreesScavenged(string nodeId, int cell, int trees);

    [LoggerMessage(EventId = 1006, Level = LogLevel.Information, Message = "Cell {Cell} released (epoch {Epoch}).")]
    private partial void LogCellReleased(int cell, long epoch);

    [LoggerMessage(EventId = 1305, Level = LogLevel.Warning, Message = "Node {NodeId} could not load workflow rules; the last known rules stay in effect.")]
    private partial void LogWorkflowRulesFailed(Exception error, string nodeId);

    [LoggerMessage(EventId = 1306, Level = LogLevel.Error,
        Message = "Node {NodeId} skipped workflow rule {RuleId}: it cannot be read ({Error}). The other rules are in effect; delete the rule.")]
    private partial void LogWorkflowRuleUndecodable(string nodeId, string ruleId, string error);

    [LoggerMessage(EventId = 1303, Level = LogLevel.Warning, Message = "Node {NodeId} could not delete orphan journal trees; retrying.")]
    private partial void LogJournalScavengeFailed(Exception error, string nodeId);

    [LoggerMessage(EventId = 1501, Level = LogLevel.Warning, Message = "{Operation} was called for namespace {RequestNamespace} with a task token of namespace {TokenNamespace} (rejected: {Enforced}; {Suppressed} similar calls not logged since the last warning).")]
    private partial void LogTokenNamespaceMismatch(string operation, string requestNamespace, string tokenNamespace, bool enforced, long suppressed);

    [LoggerMessage(EventId = 1401, Level = LogLevel.Warning, Message = "Batch job {JobId} (realm {Realm}) runner failed; its next wake restarts it.")]
    private partial void LogBatchRunnerFailed(Exception error, string realm, string jobId);

    [LoggerMessage(EventId = 1103, Level = LogLevel.Warning, Message = "Cell {Cell} {Queue} queue batch preparation failed; the page is processed task by task.")]
    private partial void LogPrepareFailed(Exception error, int cell, string queue);

    [LoggerMessage(EventId = 1102, Level = LogLevel.Error, Message = "Cell {Cell} {Queue} task ({FireAtTicks}, {TaskId}) parked after repeated failures; needs inspection.")]
    private partial void LogTaskParked(Exception error, int cell, string queue, long fireAtTicks, long taskId);
}
