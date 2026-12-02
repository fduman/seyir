using Google.Protobuf.WellKnownTypes;
using Seyir.Core.Flows;
using Seyir.Core.Queues;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Command.V1;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.Failure.V1;

namespace Seyir.Core.Tests;

/// <summary>Workflow retry politikası ve cron (Temporal semantiği).</summary>
public sealed class FlowMachineWorkflowRetryTests
{
    private static readonly DateTimeOffset T0 = new(2026, 11, 28, 9, 0, 0, TimeSpan.Zero);
    private static readonly RealmId Realm = new(Guid.Parse("8c6b1e0e-3d1a-4b3f-9a52-0d8a2f1f7c11"));

    private static FlowStartRequest Request() =>
        new(Realm, "order-1", "req-1", "OrderFlow", "orders", null, null, TimeSpan.FromSeconds(10), "client");

    private static RetryPolicy Policy(int maxAttempts) => new()
    {
        InitialInterval = Duration.FromTimeSpan(TimeSpan.FromSeconds(2)), BackoffCoefficient = 2, MaximumAttempts = maxAttempts,
    };

    /// <summary>İlk turn'ü başlatılmış flow (cron gecikmesi varsa alarmla açılır).</summary>
    private static FlowMachine Running(FlowStartRequest request, DateTimeOffset? at = null)
    {
        var now = at ?? T0;
        var m = FlowMachine.Start(request, Guid.NewGuid(), Guid.NewGuid(), now);
        var born = m.TakeChanges();
        if (m.Info.Turn is null)
        {
            var first = born.Tasks.Where(t => t.Kind == CellQueueKind.Alarm).Select(t => (Record: (AlarmRecord)t.Record, t.FireAt)).Single(a => a.Record.FirstTurn is not null);
            Assert.Equal(FlowOpResult.Ok, m.FireAlarm(first.Record, first.FireAt));
            now = first.FireAt;
        }
        Assert.Equal(FlowOpResult.Ok, m.RecordTurnStarted(m.Info.Turn!.ScheduledEventId, "poll", "worker", now));
        m.TakeChanges();
        return m;
    }

    private static Command Fail(Failure? failure = null) => new()
    {
        CommandType = CommandType.FailWorkflowExecution,
        FailWorkflowExecutionCommandAttributes = new FailWorkflowExecutionCommandAttributes { Failure = failure ?? new Failure { Message = "boom", ApplicationFailureInfo = new ApplicationFailureInfo { Type = "Oops" } } },
    };

    private static Command Complete(string result) => new()
    {
        CommandType = CommandType.CompleteWorkflowExecution,
        CompleteWorkflowExecutionCommandAttributes = new CompleteWorkflowExecutionCommandAttributes
        {
            Result = new Payloads { Payloads_ = { new Payload { Data = Google.Protobuf.ByteString.CopyFromUtf8(result) } } },
        },
    };

    private static FlowMachine Next(FlowSuccessor successor, DateTimeOffset now) =>
        FlowMachine.Start(successor.Request, successor.RunId, Guid.NewGuid(), now);

    [Fact]
    public void Failed_run_is_retried_in_a_new_run_until_attempts_run_out()
    {
        var m = Running(Request() with { RetryPolicy = Policy(maxAttempts: 2) });
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(m.Info.Turn.StartedEventId, new TurnCompletion([Fail()], "w"), T0));
        var failed = m.TakeChanges().Events[^1].WorkflowExecutionFailedEventAttributes;
        var successor = m.TakeSuccessor()!;
        Assert.Equal(RetryState.InProgress, failed.RetryState);
        Assert.Equal(successor.RunId.ToString(), failed.NewExecutionRunId);
        Assert.True(successor.CopyStartPayloads);
        Assert.True(successor.CopyLastCompletionResult); // retry önceki sonucu taşır
        Assert.Equal(TimeSpan.FromSeconds(2), successor.Request.FirstTurnDelay); // ilk geri çekilme
        Assert.Equal(ContinueAsNewInitiator.Retry, successor.Request.Continuation!.Initiator);
        Assert.Equal(2, successor.Request.Continuation.Attempt);
        Assert.Equal("boom", successor.Request.Continuation.ContinuedFailure!.Message);

        // 2. deneme (son) de başarısız: ardıl yok.
        var second = Next(successor, T0);
        var started = second.TakeChanges().Events[0].WorkflowExecutionStartedEventAttributes;
        Assert.Equal(2, started.Attempt);
        Assert.Equal(m.Info.RunId, started.FirstExecutionRunId);
        var opened = Running(successor.Request, T0);
        Assert.Equal(FlowOpResult.Ok, opened.CompleteTurn(opened.Info.Turn.StartedEventId, new TurnCompletion([Fail()], "w"), T0.AddSeconds(2)));
        Assert.Equal(RetryState.MaximumAttemptsReached, opened.TakeChanges().Events[^1].WorkflowExecutionFailedEventAttributes.RetryState);
        Assert.Null(opened.TakeSuccessor());
    }

    [Theory]
    [InlineData(200, 0, 1000)]    // kısa geri çekilme, run hemen bitti: gecikme 1 sn - ömür (Temporal gibi geri çekilme eklenmez)
    [InlineData(200, 500, 500)]   // run'ın ömrü sayılır
    [InlineData(200, 900, 200)]   // ömür + geri çekilme 1 sn'yi aştı: geri çekilme olduğu gibi
    public void Short_retry_backoff_is_raised_to_the_minimal_run_interval(int backoffMs, int lifetimeMs, int expectedMs)
    {
        // Temporal: ContinueAsNewMinBackoff (history.workflowIdReuseMinimalInterval, 1 sn).
        var policy = new RetryPolicy { InitialInterval = Duration.FromTimeSpan(TimeSpan.FromMilliseconds(backoffMs)), BackoffCoefficient = 1, MaximumAttempts = 3 };
        var m = Running(Request() with { RetryPolicy = policy });
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(m.Info.Turn.StartedEventId, new TurnCompletion([Fail()], "w"), T0.AddMilliseconds(lifetimeMs)));
        Assert.Equal(TimeSpan.FromMilliseconds(expectedMs), m.TakeSuccessor()!.Request.FirstTurnDelay);
    }

    [Fact]
    public void Lifetime_counts_from_the_execution_time_after_a_start_delay()
    {
        var policy = new RetryPolicy { InitialInterval = Duration.FromTimeSpan(TimeSpan.FromMilliseconds(100)), BackoffCoefficient = 1, MaximumAttempts = 3 };
        // 5 sn başlatma gecikmesi: ilk turn T0+5 sn'de açılır; run oradan 300 ms sonra başarısız olur.
        var m = Running(Request() with { RetryPolicy = policy, FirstTurnDelay = TimeSpan.FromSeconds(5) });
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(m.Info.Turn.StartedEventId, new TurnCompletion([Fail()], "w"), T0.AddMilliseconds(5300)));
        Assert.Equal(TimeSpan.FromMilliseconds(700), m.TakeSuccessor()!.Request.FirstTurnDelay);
    }

    [Fact]
    public void Non_retryable_failure_and_missing_policy_end_the_chain()
    {
        var m = Running(Request() with { RetryPolicy = Policy(maxAttempts: 0) });
        var fatal = new Failure { Message = "no", ApplicationFailureInfo = new ApplicationFailureInfo { NonRetryable = true } };
        m.CompleteTurn(m.Info.Turn.StartedEventId, new TurnCompletion([Fail(fatal)], "w"), T0);
        Assert.Equal(RetryState.NonRetryableFailure, m.TakeChanges().Events[^1].WorkflowExecutionFailedEventAttributes.RetryState);
        Assert.Null(m.TakeSuccessor());

        var plain = Running(Request());
        plain.CompleteTurn(plain.Info.Turn.StartedEventId, new TurnCompletion([Fail()], "w"), T0);
        Assert.Equal(RetryState.RetryPolicyNotSet, plain.TakeChanges().Events[^1].WorkflowExecutionFailedEventAttributes.RetryState);
        Assert.Null(plain.TakeSuccessor());
    }

    [Fact]
    public void Run_timeout_is_retried_but_the_end_of_the_chain_is_not()
    {
        var request = Request() with { RunTimeout = TimeSpan.FromMinutes(1), ExecutionTimeout = TimeSpan.FromMinutes(10), RetryPolicy = Policy(0) };
        var m = Running(request);
        var runTimeout = new AlarmRecord { RealmId = m.Info.RealmId, FlowId = m.Info.FlowId, RunId = m.Info.RunId, RunTimeout = new RunTimeout() };
        Assert.Equal(FlowOpResult.Ok, m.FireAlarm(runTimeout, T0.AddMinutes(1)));
        var timedOut = m.TakeChanges().Events[^1].WorkflowExecutionTimedOutEventAttributes;
        Assert.Equal(RetryState.InProgress, timedOut.RetryState);
        Assert.NotNull(m.TakeSuccessor());

        var last = Running(request);
        var lastTimeout = new AlarmRecord { RealmId = last.Info.RealmId, FlowId = last.Info.FlowId, RunId = last.Info.RunId, RunTimeout = new RunTimeout() };
        Assert.Equal(FlowOpResult.Ok, last.FireAlarm(lastTimeout, T0.AddMinutes(10)));
        Assert.Equal(RetryState.Timeout, last.TakeChanges().Events[^1].WorkflowExecutionTimedOutEventAttributes.RetryState);
        Assert.Null(last.TakeSuccessor());
    }

    [Fact]
    public void Cron_waits_for_the_next_tick_and_continues_after_each_close()
    {
        var request = Request() with { CronSchedule = "*/5 * * * *" };
        var m = FlowMachine.Start(request, Guid.NewGuid(), Guid.NewGuid(), T0.AddMinutes(2));
        var born = m.TakeChanges();
        Assert.Null(m.Info.Turn); // 09:02'de başladı, ilk zamanlama 09:05
        Assert.Equal(TimeSpan.FromMinutes(3), born.Events[0].WorkflowExecutionStartedEventAttributes.FirstWorkflowTaskBackoff.ToTimeSpan());
        Assert.Equal("*/5 * * * *", born.Events[0].WorkflowExecutionStartedEventAttributes.CronSchedule);

        var run = Running(request, T0.AddMinutes(2));
        Assert.Equal(FlowOpResult.Ok, run.CompleteTurn(run.Info.Turn.StartedEventId, new TurnCompletion([Complete("ok")], "w"), T0.AddMinutes(6)));
        var completed = run.TakeChanges().Events[^1].WorkflowExecutionCompletedEventAttributes;
        var successor = run.TakeSuccessor()!;
        Assert.Equal(successor.RunId.ToString(), completed.NewExecutionRunId);
        Assert.Equal(TimeSpan.FromMinutes(4), successor.Request.FirstTurnDelay); // 09:06 → 09:10
        Assert.Equal(ContinueAsNewInitiator.CronSchedule, successor.Request.Continuation!.Initiator);
        Assert.Equal("ok", successor.Request.Continuation.LastCompletionResult!.Payloads_[0].Data.ToStringUtf8());
        Assert.False(successor.CopyLastCompletionResult); // başarılı kapanışın sonucu aynen geçer

        // Sonlandırma cron'u durdurur.
        var stopped = Running(request, T0.AddMinutes(2));
        stopped.Terminate("dur", null, "operator", T0.AddMinutes(6));
        Assert.Null(stopped.TakeSuccessor());
    }

    [Fact]
    public void Cron_follows_a_failure_only_after_retries_are_exhausted()
    {
        var request = Request() with { CronSchedule = "@hourly", RetryPolicy = Policy(maxAttempts: 1) };
        var m = Running(request, T0.AddMinutes(30));
        m.CompleteTurn(m.Info.Turn.StartedEventId, new TurnCompletion([Fail()], "w"), T0.AddHours(1).AddMinutes(10));
        var failed = m.TakeChanges().Events[^1].WorkflowExecutionFailedEventAttributes;
        Assert.Equal(RetryState.MaximumAttemptsReached, failed.RetryState);
        var successor = m.TakeSuccessor()!;
        Assert.Equal(ContinueAsNewInitiator.CronSchedule, successor.Request.Continuation!.Initiator);
        Assert.Equal(1, successor.Request.Continuation.Attempt);
        Assert.Equal("boom", successor.Request.Continuation.ContinuedFailure!.Message);
    }

    [Theory]
    [InlineData("*/5 * * * *", "2026-11-28T09:05:00Z")]
    [InlineData("@hourly", "2026-11-28T10:00:00Z")]
    [InlineData("@daily", "2026-11-29T00:00:00Z")]
    [InlineData("@every 90s", "2026-11-28T09:02:00Z")]
    [InlineData("@every 1h30m", "2026-11-28T10:30:30Z")]
    [InlineData("CRON_TZ=Europe/Istanbul 0 12 * * *", "2026-11-29T09:00:00Z")]
    [InlineData("TZ=Europe/Istanbul\t0 12 * * *", "2026-11-29T09:00:00Z")]
    [InlineData("0 0 1,15 * 1", "2026-11-30T00:00:00Z")] // robfig: gün-ay VEYA gün-hafta (30 Kasım pazartesi)
    [InlineData("0 0 1 * 1", "2026-11-30T00:00:00Z")]
    [InlineData("0 0 */2 * 1", "2026-11-29T00:00:00Z")] // "*/2" kısıtlı sayılır: 29 Kasım tek gün
    [InlineData("@every 500ms", "2026-11-28T09:00:31Z")] // bir saniyeye yükselir
    [InlineData("@every 1500ms", "2026-11-28T09:00:31Z")] // kesirli saniye atılır
    public void Cron_expressions_follow_robfig_rules(string schedule, string expected)
    {
        var cron = WorkflowCron.Parse(schedule, out string? error);
        Assert.Null(error);
        Assert.Equal(DateTimeOffset.Parse(expected, System.Globalization.CultureInfo.InvariantCulture), cron!.Next(new DateTimeOffset(2026, 11, 28, 9, 0, 30, TimeSpan.Zero)));
    }

    [Theory]
    [InlineData("* * * *")]
    [InlineData("0 0 * * * *")]
    [InlineData("@every_minute")]
    [InlineData("@every 0s")]
    [InlineData("@every 99999999h")]
    [InlineData("@HOURLY")]
    [InlineData("CRON_TZ=Mars/Olympus 0 * * * *")]
    [InlineData("not a cron")]
    public void Invalid_cron_expressions_are_rejected(string schedule)
    {
        Assert.Null(WorkflowCron.Parse(schedule, out string? error));
        Assert.NotNull(error);
    }

    [Fact]
    public void Cron_that_never_fires_is_rejected()
    {
        Assert.NotNull(WorkflowCron.Parse("0 0 30 2 *", out _)); // ayrıştırılır...
        Assert.Equal("Cron schedule never fires.", CronValidation.Validate("0 0 30 2 *", T0)); // ...ama hiç tetiklenmez
        Assert.Null(CronValidation.Validate("@daily", T0));
    }
}
