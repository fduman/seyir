using Google.Protobuf;
using Seyir.Core.Flows;
using Seyir.Core.Queues;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Batch.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.WorkflowService.V1;

namespace Seyir.Core.Tests;

/// <summary>Batch işi: turn'süz flow; uyanma alarmı yürütücüyü başlatır, checkpoint ilerlemeyi yazar ve uyanmayı yeniler.</summary>
public sealed class FlowMachineBatchTests
{
    private static readonly DateTimeOffset T0 = new(2026, 12, 1, 9, 0, 0, TimeSpan.Zero);
    private static readonly RealmId Realm = new(Guid.Parse("8c6b1e0e-3d1a-4b3f-9a52-0d8a2f1f7c11"));

    private static FlowMachine Start()
    {
        var request = new StartBatchOperationRequest
        {
            Namespace = "default", JobId = "job", Reason = "r", VisibilityQuery = "WorkflowType = 'x'",
            TerminationOperation = new BatchOperationTermination(),
        };
        return FlowMachine.Start(new FlowStartRequest(Realm, FlowMachine.BatchFlowId("job"), "req", "temporal-sys-batch-workflow",
            "temporal-sys-batcher", null, null, TimeSpan.Zero, "client") { Batch = new BatchStart(request, 7) }, Guid.NewGuid(), Guid.NewGuid(), T0);
    }

    private static PendingTask Wake(FlowChanges c) =>
        c.Tasks.Single(t => t.Kind == CellQueueKind.Alarm && ((AlarmRecord)t.Record).BatchWake is not null);

    private static BatchProgress Progress(long ok, long failed, string token = "", params string[] errors) =>
        new(ok, failed, ByteString.CopyFromUtf8(token), 0, errors);

    [Fact]
    public void Start_wakes_the_runner_immediately_without_a_turn()
    {
        var m = Start();
        var c = m.TakeChanges();
        Assert.True(m.IsBatch);
        Assert.False(m.HasTurns);
        Assert.Null(m.Info.Turn);
        Assert.Equal(7, m.Info.Batch.TotalEstimate);
        Assert.Equal(T0, Wake(c).FireAt);
        Assert.DoesNotContain(c.Tasks, t => t.Kind == CellQueueKind.Dispatch);
    }

    [Fact]
    public void A_current_wake_rearms_itself_and_a_checkpoint_makes_older_wakes_stale()
    {
        var m = Start();
        var first = (AlarmRecord)Wake(m.TakeChanges()).Record;
        Assert.Equal(FlowOpResult.Ok, m.FireAlarm(first, T0));
        var rearmed = Wake(m.TakeChanges());
        Assert.Equal(T0 + FlowMachine.BatchLease, rearmed.FireAt);

        Assert.Equal(FlowOpResult.Ok, m.CheckpointBatch(0, Progress(3, 1, "next", "wf-9: NotFound"), done: false, T0.AddSeconds(5)));
        var afterCheckpoint = Wake(m.TakeChanges());
        Assert.Equal(T0.AddSeconds(5) + FlowMachine.BatchLease, afterCheckpoint.FireAt);
        Assert.Equal(1, ((AlarmRecord)afterCheckpoint.Record).BatchWake.ProgressVersion);
        Assert.Equal(FlowOpResult.Stale, m.FireAlarm((AlarmRecord)rearmed.Record, T0 + FlowMachine.BatchLease));

        var state = m.Info.Batch;
        Assert.Equal((3L, 1L, "next"), (state.SuccessCount, state.FailureCount, state.PageToken.ToStringUtf8()));
        Assert.Equal(["wf-9: NotFound"], state.RecentErrors);
        // Eski sürümle checkpoint (başka bir yürütücü ilerletmiş): bayat, durum değişmez.
        Assert.Equal(FlowOpResult.Stale, m.CheckpointBatch(0, Progress(5, 0), done: false, T0.AddSeconds(6)));
        Assert.Equal(3, m.Info.Batch.SuccessCount);
    }

    [Fact]
    public void Last_checkpoint_completes_the_job_and_a_failure_fails_it()
    {
        var m = Start();
        m.TakeChanges();
        Assert.Equal(FlowOpResult.Ok, m.CheckpointBatch(0, Progress(2, 0), done: true, T0.AddSeconds(1)));
        Assert.False(m.IsRunning);
        Assert.Equal((int)WorkflowExecutionStatus.Completed, m.Info.Status);
        Assert.DoesNotContain(m.TakeChanges().Tasks, t => t.Kind == CellQueueKind.Alarm && ((AlarmRecord)t.Record).BatchWake is not null);
        Assert.Equal(FlowOpResult.Closed, m.CheckpointBatch(1, Progress(1, 0), done: true, T0.AddSeconds(2)));

        var failed = Start();
        failed.TakeChanges();
        Assert.Equal(FlowOpResult.Ok, failed.CheckpointBatch(0, Progress(0, 0), done: true, T0.AddSeconds(1), failure: "invalid query"));
        Assert.Equal((int)WorkflowExecutionStatus.Failed, failed.Info.Status);
    }

    [Fact]
    public void Recent_errors_keep_only_the_newest()
    {
        var m = Start();
        m.TakeChanges();
        var errors = Enumerable.Range(0, 25).Select(i => $"e{i}").ToArray();
        Assert.Equal(FlowOpResult.Ok, m.CheckpointBatch(0, Progress(0, 25, "", errors), done: false, T0));
        Assert.Equal(FlowMachine.BatchRecentErrors, m.Info.Batch.RecentErrors.Count);
        Assert.Equal("e24", m.Info.Batch.RecentErrors[^1]);
    }
}
