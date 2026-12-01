using Google.Protobuf.WellKnownTypes;
using Seyir.Core.Flows;
using Seyir.Core.Queues;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Command.V1;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.Failure.V1;

namespace Seyir.Core.Tests;

/// <summary>
/// Activity yeniden denemeleri ve dört zaman aşımı (Temporal semantiği): denemeler journal'a yazılmaz, yalnızca son
/// sonuç yazılır; geri çekilme retry politikasına göre; önceki denemenin geç yanıtı reddedilir.
/// </summary>
public sealed class FlowMachineRetryTests
{
    private static readonly DateTimeOffset T0 = new(2026, 11, 28, 9, 0, 0, TimeSpan.Zero);
    private static readonly RealmId Realm = new(Guid.Parse("8c6b1e0e-3d1a-4b3f-9a52-0d8a2f1f7c11"));

    private static Failure AppFailure(string type = "Oops", bool nonRetryable = false) =>
        new() { Message = "boom", ApplicationFailureInfo = new ApplicationFailureInfo { Type = type, NonRetryable = nonRetryable } };

    /// <summary>Tek activity zamanlanmış, turn'ü bitmiş bir flow; step'in scheduled ID'si döner.</summary>
    private static (FlowMachine Machine, long Step) WithActivity(Action<ScheduleActivityTaskCommandAttributes>? configure = null)
    {
        var m = FlowMachine.Start(new FlowStartRequest(Realm, "order-1", "req-1", "OrderFlow", "orders", null, null,
            TimeSpan.FromSeconds(10), "client"), Guid.NewGuid(), Guid.NewGuid(), T0);
        Assert.Equal(FlowOpResult.Ok, m.RecordTurnStarted(m.Info.Turn.ScheduledEventId, "poll-1", "worker", T0));
        var attrs = new ScheduleActivityTaskCommandAttributes
        {
            ActivityId = "a1",
            ActivityType = new ActivityType { Name = "Charge" },
            StartToCloseTimeout = Duration.FromTimeSpan(TimeSpan.FromMinutes(1)),
        };
        configure?.Invoke(attrs);
        var command = new Command { CommandType = CommandType.ScheduleActivityTask, ScheduleActivityTaskCommandAttributes = attrs };
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(m.Info.Turn.StartedEventId, new TurnCompletion([command], "worker"), T0));
        m.TakeChanges();
        return (m, m.Steps.Keys.Single());
    }

    private static AlarmRecord SingleAlarm(FlowChanges c, Func<AlarmRecord, bool> match) =>
        c.Tasks.Where(t => t.Kind == CellQueueKind.Alarm).Select(t => (AlarmRecord)t.Record).Single(match);

    [Fact]
    public void Default_policy_is_written_into_the_scheduled_event()
    {
        var m = FlowMachine.Start(new FlowStartRequest(Realm, "o", "r", "W", "q", null, null, TimeSpan.FromSeconds(10), "c"), Guid.NewGuid(), Guid.NewGuid(), T0);
        m.RecordTurnStarted(m.Info.Turn.ScheduledEventId, "p", "w", T0);
        var command = new Command
        {
            CommandType = CommandType.ScheduleActivityTask,
            ScheduleActivityTaskCommandAttributes = new ScheduleActivityTaskCommandAttributes
            {
                ActivityId = "a1", ActivityType = new ActivityType { Name = "A" }, StartToCloseTimeout = Duration.FromTimeSpan(TimeSpan.FromSeconds(5)),
            },
        };
        m.CompleteTurn(m.Info.Turn.StartedEventId, new TurnCompletion([command], "w"), T0);
        var policy = m.TakeChanges().Events.Single(e => e.EventType == EventType.ActivityTaskScheduled).ActivityTaskScheduledEventAttributes.RetryPolicy;
        Assert.Equal(TimeSpan.FromSeconds(1), policy.InitialInterval.ToTimeSpan());
        Assert.Equal(2.0, policy.BackoffCoefficient);
        Assert.Equal(TimeSpan.FromSeconds(100), policy.MaximumInterval.ToTimeSpan());
        Assert.Equal(0, policy.MaximumAttempts);
    }

    [Fact]
    public void Failed_attempt_is_retried_after_backoff_and_only_the_last_result_is_journaled()
    {
        var (m, id) = WithActivity(a => a.RetryPolicy = new RetryPolicy
        {
            InitialInterval = Duration.FromTimeSpan(TimeSpan.FromSeconds(2)), BackoffCoefficient = 3, MaximumAttempts = 3,
        });
        m.RecordStepStarted(id, "p1", "worker-1", T0);
        m.TakeChanges();

        // 1. deneme başarısız: olay yok, 2 sn sonra yeniden deneme alarmı.
        Assert.Equal(FlowOpResult.Ok, m.FailStep(id, AppFailure(), "worker-1", T0, attempt: 1));
        var c1 = m.TakeChanges();
        Assert.Empty(c1.Events);
        var retry1 = SingleAlarm(c1, a => a.StepRetry is not null);
        Assert.Equal(T0.AddSeconds(2), c1.Tasks.Single(t => ReferenceEquals(t.Record, retry1)).FireAt);
        Assert.True(((WaitReason)m.Info.WaitReasons).HasFlag(WaitReason.RetryBackoff));
        Assert.Equal(FlowOpResult.Stale, m.RecordStepStarted(id, "early", "w", T0.AddSeconds(1))); // geri çekilmede başlatılamaz

        // Geri çekilme bitti: yeniden dağıtılır.
        Assert.Equal(FlowOpResult.Ok, m.FireAlarm(retry1, T0.AddSeconds(2)));
        var dispatched = m.TakeChanges();
        Assert.Contains(dispatched.Tasks, t => t.Kind == CellQueueKind.Dispatch && ((DispatchRecord)t.Record).Step.ScheduledEventId == id);
        Assert.Equal(2, m.Steps[id].Attempt);
        Assert.Equal(T0.AddSeconds(2), m.Steps[id].AttemptScheduledTime.ToDateTimeOffset());

        // 2. deneme de başarısız: geri çekilme 2 × 3 = 6 sn.
        m.RecordStepStarted(id, "p2", "worker-2", T0.AddSeconds(3));
        Assert.Equal(FlowOpResult.Stale, m.CompleteStep(id, null, "worker-1", T0.AddSeconds(3), attempt: 1)); // geç kalan eski deneme
        m.FailStep(id, AppFailure(), "worker-2", T0.AddSeconds(4), attempt: 2);
        var c2 = m.TakeChanges();
        Assert.Equal(T0.AddSeconds(10), c2.Tasks.Single(t => t.Kind == CellQueueKind.Alarm && ((AlarmRecord)t.Record).StepRetry is not null).FireAt);

        // 3. deneme (son) başarısız: ActivityTaskFailed, MaximumAttemptsReached; Started son denemeyi ve önceki hatayı taşır.
        m.FireAlarm(SingleAlarm(c2, a => a.StepRetry is not null), T0.AddSeconds(10));
        m.RecordStepStarted(id, "p3", "worker-3", T0.AddSeconds(11));
        m.FailStep(id, AppFailure(), "worker-3", T0.AddSeconds(12), attempt: 3);
        var final = m.TakeChanges();
        var started = final.Events.Single(e => e.EventType == EventType.ActivityTaskStarted).ActivityTaskStartedEventAttributes;
        Assert.Equal(3, started.Attempt);
        Assert.NotNull(started.LastFailure);
        Assert.Equal(RetryState.MaximumAttemptsReached,
            final.Events.Single(e => e.EventType == EventType.ActivityTaskFailed).ActivityTaskFailedEventAttributes.RetryState);
        Assert.Empty(m.Steps);
    }

    [Fact]
    public void Non_retryable_failures_are_not_retried()
    {
        var (m, id) = WithActivity(a => a.RetryPolicy = new RetryPolicy { NonRetryableErrorTypes = { "CardDeclined" } });
        m.RecordStepStarted(id, "p", "w", T0);
        m.FailStep(id, AppFailure("CardDeclined"), "w", T0);
        var c = m.TakeChanges();
        Assert.Equal(RetryState.NonRetryableFailure,
            c.Events.Single(e => e.EventType == EventType.ActivityTaskFailed).ActivityTaskFailedEventAttributes.RetryState);

        var (m2, id2) = WithActivity();
        m2.RecordStepStarted(id2, "p", "w", T0);
        m2.FailStep(id2, AppFailure(nonRetryable: true), "w", T0);
        Assert.Contains(m2.TakeChanges().Events, e => e.EventType == EventType.ActivityTaskFailed);
    }

    [Fact]
    public void Retry_that_would_start_after_schedule_to_close_ends_with_timeout_state()
    {
        var (m, id) = WithActivity(a => a.ScheduleToCloseTimeout = Duration.FromTimeSpan(TimeSpan.FromSeconds(3)));
        m.RecordStepStarted(id, "p", "w", T0);
        m.FailStep(id, AppFailure(), "w", T0.AddSeconds(1)); // geri çekilme 1 sn: 2. deneme 2. saniyede, sınırın (3 sn) içinde
        Assert.Empty(m.TakeChanges().Events);
        // 2. deneme başlar ve başarısız olur; sonraki geri çekilme (2 sn) 4. saniyede biterdi > 3 sn: yeniden denenmez.
        var retry = m.Steps[id].RetryAt!.ToDateTimeOffset();
        m.FireAlarm(new AlarmRecord { RealmId = m.Info.RealmId, FlowId = m.Info.FlowId, RunId = m.Info.RunId,
            StepRetry = new StepRetry { ScheduledEventId = id, Attempt = 2 } }, retry);
        m.RecordStepStarted(id, "p2", "w", retry);
        m.FailStep(id, AppFailure(), "w", retry, attempt: 2);
        Assert.Equal(RetryState.Timeout,
            m.TakeChanges().Events.Single(e => e.EventType == EventType.ActivityTaskFailed).ActivityTaskFailedEventAttributes.RetryState);
    }

    [Fact]
    public void Start_to_close_timeout_is_retried_and_schedule_to_close_covers_all_attempts()
    {
        var (m, id) = WithActivity(a =>
        {
            a.StartToCloseTimeout = Duration.FromTimeSpan(TimeSpan.FromSeconds(10));
            a.ScheduleToCloseTimeout = Duration.FromTimeSpan(TimeSpan.FromMinutes(1));
        });
        var scheduleToClose = SingleAlarmOf(m, id);
        m.RecordStepStarted(id, "p", "w", T0);
        var startToClose = SingleAlarm(m.TakeChanges(), a => a.StepTimeout is { TimeoutType: (int)TimeoutType.StartToClose });

        Assert.Equal(FlowOpResult.Ok, m.FireAlarm(startToClose, T0.AddSeconds(10)));
        Assert.Empty(m.TakeChanges().Events); // yeniden denenir
        Assert.Equal(2, m.Steps[id].Attempt);
        Assert.Equal(TimeoutType.StartToClose, m.Steps[id].LastFailure.TimeoutFailureInfo.TimeoutType);

        // Toplam süre doldu: deneme ne olursa olsun zaman aşımı, yeniden denenmez.
        Assert.Equal(FlowOpResult.Ok, m.FireAlarm(scheduleToClose, T0.AddMinutes(1)));
        var timedOut = m.TakeChanges().Events.Single(e => e.EventType == EventType.ActivityTaskTimedOut).ActivityTaskTimedOutEventAttributes;
        Assert.Equal(RetryState.Timeout, timedOut.RetryState);
        Assert.Equal(TimeoutType.ScheduleToClose, timedOut.Failure.TimeoutFailureInfo.TimeoutType);
        Assert.Empty(m.Steps);
        Assert.Equal(0, (int)((WaitReason)m.Info.WaitReasons & (WaitReason.RetryBackoff | WaitReason.ActivityInLane)));
    }

    /// <summary>ScheduleToClose alarmı step zamanlanırken kurulur; testin baştan aldığı kayıt.</summary>
    private static AlarmRecord SingleAlarmOf(FlowMachine m, long id) => new()
    {
        RealmId = m.Info.RealmId, FlowId = m.Info.FlowId, RunId = m.Info.RunId,
        StepTimeout = new StepTimeout { ScheduledEventId = id, Attempt = 0, TimeoutType = (int)TimeoutType.ScheduleToClose },
    };

    [Fact]
    public void Heartbeat_timeout_is_measured_from_the_last_heartbeat_and_carries_its_details()
    {
        var (m, id) = WithActivity(a =>
        {
            a.HeartbeatTimeout = Duration.FromTimeSpan(TimeSpan.FromSeconds(10));
            a.RetryPolicy = new RetryPolicy { MaximumAttempts = 1 };
        });
        m.RecordStepStarted(id, "p", "w", T0);
        var heartbeatAlarm = SingleAlarm(m.TakeChanges(), a => a.StepTimeout is { TimeoutType: (int)TimeoutType.Heartbeat });

        var details = new Payloads { Payloads_ = { new Payload { Data = Google.Protobuf.ByteString.CopyFromUtf8("42%") } } };
        Assert.Equal(FlowOpResult.Ok, m.RecordStepHeartbeat(id, details, T0.AddSeconds(6), out var cancel, attempt: 1));
        Assert.False(cancel.CancelRequested);
        m.TakeChanges();

        // 10. saniyede alarm ateşlenir ama son heartbeat 6. saniyede: 16. saniyeye ertelenir.
        Assert.Equal(FlowOpResult.Ok, m.FireAlarm(heartbeatAlarm, T0.AddSeconds(10)));
        var postponed = m.TakeChanges();
        Assert.Empty(postponed.Events);
        var next = postponed.Tasks.Single(t => t.Kind == CellQueueKind.Alarm);
        Assert.Equal(T0.AddSeconds(16), next.FireAt);

        Assert.Equal(FlowOpResult.Ok, m.FireAlarm((AlarmRecord)next.Record, T0.AddSeconds(16)));
        var timedOut = m.TakeChanges().Events.Single(e => e.EventType == EventType.ActivityTaskTimedOut).ActivityTaskTimedOutEventAttributes;
        Assert.Equal(TimeoutType.Heartbeat, timedOut.Failure.TimeoutFailureInfo.TimeoutType);
        Assert.Equal(details, timedOut.Failure.TimeoutFailureInfo.LastHeartbeatDetails);
        Assert.Equal(RetryState.MaximumAttemptsReached, timedOut.RetryState);
    }

    [Fact]
    public void Cancel_during_backoff_cancels_immediately()
    {
        var (m, id) = WithActivity();
        m.RecordStepStarted(id, "p", "w", T0);
        m.FailStep(id, AppFailure(), "w", T0);
        Assert.NotNull(m.Steps[id].RetryAt);

        // Bir signal turn açar; workflow geri çekilmedeki activity'yi iptal eder.
        m.Signal("stop", null, null, "client", "sig-1", T0);
        Assert.Equal(FlowOpResult.Ok, m.RecordTurnStarted(m.Info.Turn.ScheduledEventId, "t2", "w", T0));
        m.TakeChanges();
        var cancel = new Command
        {
            CommandType = CommandType.RequestCancelActivityTask,
            RequestCancelActivityTaskCommandAttributes = new RequestCancelActivityTaskCommandAttributes { ScheduledEventId = id },
        };
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(m.Info.Turn.StartedEventId, new TurnCompletion([cancel], "w"), T0));
        var c = m.TakeChanges();
        Assert.Contains(c.Events, e => e.EventType == EventType.ActivityTaskCanceled);
        Assert.Empty(m.Steps);
        Assert.False(((WaitReason)m.Info.WaitReasons).HasFlag(WaitReason.RetryBackoff));
    }

    /// <summary>Signal ile turn açıp step için iptal isteği gönderir.</summary>
    private static void RequestCancel(FlowMachine m, long id, DateTimeOffset now)
    {
        m.Signal("stop", null, null, "client", "sig-" + now.Ticks, now);
        Assert.Equal(FlowOpResult.Ok, m.RecordTurnStarted(m.Info.Turn.ScheduledEventId, "t-" + now.Ticks, "w", now));
        var cancel = new Command
        {
            CommandType = CommandType.RequestCancelActivityTask,
            RequestCancelActivityTaskCommandAttributes = new RequestCancelActivityTaskCommandAttributes { ScheduledEventId = id },
        };
        Assert.Equal(FlowOpResult.Ok, m.CompleteTurn(m.Info.Turn.StartedEventId, new TurnCompletion([cancel], "w"), now));
        m.TakeChanges();
    }

    [Fact]
    public void Failure_after_cancel_request_is_not_retried()
    {
        var (m, id) = WithActivity();
        m.RecordStepStarted(id, "p", "w", T0);
        RequestCancel(m, id, T0);
        m.FailStep(id, AppFailure(), "w", T0, attempt: 1);
        var failed = m.TakeChanges().Events.Single(e => e.EventType == EventType.ActivityTaskFailed).ActivityTaskFailedEventAttributes;
        Assert.Equal(RetryState.CancelRequested, failed.RetryState);
        Assert.Empty(m.Steps);
    }

    [Fact]
    public void Worker_reported_cancellation_is_not_retried()
    {
        var (m, id) = WithActivity();
        m.RecordStepStarted(id, "p", "w", T0);
        m.FailStep(id, new Failure { Message = "canceled", CanceledFailureInfo = new CanceledFailureInfo() }, "w", T0);
        Assert.Equal(RetryState.NonRetryableFailure,
            m.TakeChanges().Events.Single(e => e.EventType == EventType.ActivityTaskFailed).ActivityTaskFailedEventAttributes.RetryState);
    }

    [Fact]
    public void Repeated_timeouts_do_not_nest_failures()
    {
        var (m, id) = WithActivity(a =>
        {
            a.StartToCloseTimeout = Duration.FromTimeSpan(TimeSpan.FromSeconds(1));
            a.RetryPolicy = new RetryPolicy { MaximumAttempts = 4 };
        });
        var now = T0;
        for (int attempt = 1; attempt <= 4; attempt++)
        {
            m.RecordStepStarted(id, "p" + attempt, "w", now);
            var timeout = SingleAlarm(m.TakeChanges(), a => a.StepTimeout is { TimeoutType: (int)TimeoutType.StartToClose });
            now = now.AddSeconds(1);
            Assert.Equal(FlowOpResult.Ok, m.FireAlarm(timeout, now));
            if (attempt < 4)
            {
                Assert.Null(m.Steps[id].LastFailure.Cause);
                var changes = m.TakeChanges();
                now = m.Steps[id].RetryAt.ToDateTimeOffset();
                m.FireAlarm(SingleAlarm(changes, a => a.StepRetry is not null), now);
            }
        }
        var timedOut = m.TakeChanges().Events.Single(e => e.EventType == EventType.ActivityTaskTimedOut).ActivityTaskTimedOutEventAttributes;
        Assert.Equal(RetryState.MaximumAttemptsReached, timedOut.RetryState);
        Assert.NotNull(timedOut.Failure.Cause);
        Assert.Null(timedOut.Failure.Cause.Cause); // zincir bir katman
    }

    [Fact]
    public void Unstarted_activity_with_only_schedule_to_close_times_out_as_schedule_to_start()
    {
        // ScheduleToStart ScheduleToClose'a eşitlenir; ikisi aynı anda dolar, Temporal türe göre sıralar (features:
        // eager_activity/non_remote_activities_worker). Alarmların sırası belirsiz: ScheduleToClose önce gelse de sonuç aynı.
        var (m, id) = WithActivity(a => a.ScheduleToCloseTimeout = Duration.FromTimeSpan(TimeSpan.FromSeconds(3)));
        var scheduleToClose = SingleAlarmOf(m, id);

        Assert.Equal(FlowOpResult.Ok, m.FireAlarm(scheduleToClose, T0.AddSeconds(3)));
        var timedOut = m.TakeChanges().Events.Single(e => e.EventType == EventType.ActivityTaskTimedOut).ActivityTaskTimedOutEventAttributes;
        Assert.Equal(TimeoutType.ScheduleToStart, timedOut.Failure.TimeoutFailureInfo.TimeoutType);
        Assert.Equal(RetryState.Timeout, timedOut.RetryState);
    }

    /// <summary>1. deneme düşer, 2. deneme geri çekilmeden sonra dağıtılır (başlamaz).</summary>
    private static (FlowMachine Machine, long Step, DateTimeOffset Retry) WithUnstartedSecondAttempt()
    {
        var (m, id) = WithActivity(a => a.ScheduleToCloseTimeout = Duration.FromTimeSpan(TimeSpan.FromSeconds(60)));
        m.RecordStepStarted(id, "p", "w", T0);
        m.FailStep(id, AppFailure(), "w", T0.AddSeconds(0.1));
        var retry = m.Steps[id].RetryAt!.ToDateTimeOffset();
        Assert.Equal(FlowOpResult.Ok, m.FireAlarm(new AlarmRecord { RealmId = m.Info.RealmId, FlowId = m.Info.FlowId, RunId = m.Info.RunId,
            StepRetry = new StepRetry { ScheduledEventId = id, Attempt = 2 } }, retry));
        m.TakeChanges();
        return (m, id, retry);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(5)] // alarm geç işlendi: 2. denemenin ScheduleToStart'ı da dolmuş, ama son tarihi ScheduleToClose'dan sonra
    public void Unstarted_retry_attempt_times_out_as_schedule_to_close_even_when_the_alarm_is_late(int lateSeconds)
    {
        var (m, id, _) = WithUnstartedSecondAttempt();
        Assert.Equal(FlowOpResult.Ok, m.FireAlarm(SingleAlarmOf(m, id), T0.AddSeconds(60 + lateSeconds)));
        var timedOut = m.TakeChanges().Events.Single(e => e.EventType == EventType.ActivityTaskTimedOut).ActivityTaskTimedOutEventAttributes;
        Assert.Equal(TimeoutType.ScheduleToClose, timedOut.Failure.TimeoutFailureInfo.TimeoutType);
    }

    [Fact]
    public void Schedule_to_close_during_retry_backoff_is_reported_as_schedule_to_close()
    {
        var (m, id) = WithActivity(a =>
        {
            a.ScheduleToCloseTimeout = Duration.FromTimeSpan(TimeSpan.FromSeconds(60));
            a.RetryPolicy = new RetryPolicy { InitialInterval = Duration.FromTimeSpan(TimeSpan.FromSeconds(50)) };
        });
        m.RecordStepStarted(id, "p", "w", T0);
        m.FailStep(id, AppFailure(), "w", T0.AddSeconds(1)); // geri çekilme 51. saniyeye kadar
        m.TakeChanges();
        Assert.NotNull(m.Steps[id].RetryAt);

        Assert.Equal(FlowOpResult.Ok, m.FireAlarm(SingleAlarmOf(m, id), T0.AddSeconds(60)));
        var timedOut = m.TakeChanges().Events.Single(e => e.EventType == EventType.ActivityTaskTimedOut).ActivityTaskTimedOutEventAttributes;
        Assert.Equal(TimeoutType.ScheduleToClose, timedOut.Failure.TimeoutFailureInfo.TimeoutType);
    }

    [Theory]
    [InlineData(true)]  // ScheduleToStart alarmı ateşlenir
    [InlineData(false)] // ScheduleToClose alarmı önce gelir (ScheduleToStart'ınki gecikti)
    public void Explicit_schedule_to_start_timeout_keeps_its_type(bool scheduleToStartAlarm)
    {
        var (m, id) = WithActivity(a =>
        {
            a.ScheduleToStartTimeout = Duration.FromTimeSpan(TimeSpan.FromSeconds(2));
            a.ScheduleToCloseTimeout = Duration.FromTimeSpan(TimeSpan.FromSeconds(10));
        });
        var alarm = scheduleToStartAlarm
            ? new AlarmRecord { RealmId = m.Info.RealmId, FlowId = m.Info.FlowId, RunId = m.Info.RunId,
                StepTimeout = new StepTimeout { ScheduledEventId = id, Attempt = 1, TimeoutType = (int)TimeoutType.ScheduleToStart } }
            : SingleAlarmOf(m, id);

        Assert.Equal(FlowOpResult.Ok, m.FireAlarm(alarm, T0.AddSeconds(scheduleToStartAlarm ? 2 : 10)));
        var timedOut = m.TakeChanges().Events.Single(e => e.EventType == EventType.ActivityTaskTimedOut).ActivityTaskTimedOutEventAttributes;
        Assert.Equal(TimeoutType.ScheduleToStart, timedOut.Failure.TimeoutFailureInfo.TimeoutType);
        Assert.Equal(RetryState.Timeout, timedOut.RetryState);
    }

    [Fact]
    public void Activity_retry_and_final_result_are_observed_for_metrics()
    {
        var (m, id) = WithActivity();
        m.TakeObservations();
        m.RecordStepStarted(id, "p", "w", T0.AddSeconds(1));
        m.FailStep(id, AppFailure(), "w", T0.AddSeconds(3));
        var retried = m.TakeObservations();
        Assert.Contains(retried, o => o.Kind == FlowObservationKind.TaskStarted && o.TaskType == FlowMachine.TaskTypeActivity && o.Total == TimeSpan.FromSeconds(1));
        var failed = Assert.Single(retried, o => o.Kind == FlowObservationKind.ActivityAttemptFailed);
        Assert.Equal((ActivityResult.Failed, TimeSpan.FromSeconds(2), "Charge"), (failed.Result, failed.AttemptDuration, failed.ActivityType));

        var retry = m.Steps[id].RetryAt!.ToDateTimeOffset();
        m.FireAlarm(new AlarmRecord { RealmId = m.Info.RealmId, FlowId = m.Info.FlowId, RunId = m.Info.RunId,
            StepRetry = new StepRetry { ScheduledEventId = id, Attempt = 2 } }, retry);
        m.RecordStepStarted(id, "p2", "w", retry);
        m.CompleteStep(id, null, "w", retry.AddSeconds(1), attempt: 2);
        var closed = Assert.Single(m.TakeObservations(), o => o.Kind == FlowObservationKind.ActivityClosed);
        Assert.Equal(ActivityResult.Succeeded, closed.Result);
        Assert.Equal(retry.AddSeconds(1) - T0, closed.Total); // ilk zamanlamadan
        Assert.Empty(m.TakeObservations()); // alınan gözlemler temizlenir
    }

    [Fact]
    public void Final_timeout_is_observed_with_the_timer_that_fired_not_the_rewritten_type()
    {
        // StartToClose doldu, sonraki deneme ScheduleToClose'u aşardı: olay ScheduleToClose yazar, metrik StartToClose
        // (Temporal: timeout_type ateşlenen zamanlayıcı).
        var (m, id) = WithActivity(a =>
        {
            a.StartToCloseTimeout = Duration.FromTimeSpan(TimeSpan.FromSeconds(5));
            a.ScheduleToCloseTimeout = Duration.FromTimeSpan(TimeSpan.FromSeconds(5.5));
        });
        m.RecordStepStarted(id, "p", "w", T0);
        var timeout = SingleAlarm(m.TakeChanges(), a => a.StepTimeout is { TimeoutType: (int)TimeoutType.StartToClose });
        m.TakeObservations();
        m.FireAlarm(timeout, T0.AddSeconds(5));

        var closed = Assert.Single(m.TakeObservations(), o => o.Kind == FlowObservationKind.ActivityClosed);
        Assert.Equal((ActivityResult.TimedOut, TimeoutType.StartToClose), (closed.Result, closed.TimeoutType));
        Assert.Null(closed.AttemptDuration);
    }

    [Fact]
    public void Worker_failure_carrying_timeout_info_is_observed_as_a_failure()
    {
        var (m, id) = WithActivity();
        m.RecordStepStarted(id, "p", "w", T0);
        m.TakeObservations();
        var failure = new Failure { Message = "iç zaman aşımı", TimeoutFailureInfo = new TimeoutFailureInfo { TimeoutType = TimeoutType.StartToClose } };
        m.FailStep(id, failure, "w", T0.AddSeconds(1));

        var retried = Assert.Single(m.TakeObservations(), o => o.Kind == FlowObservationKind.ActivityAttemptFailed);
        Assert.Equal(ActivityResult.Failed, retried.Result); // yol worker hatası: biçimine bakılmaz
        Assert.Equal(TimeSpan.FromSeconds(1), retried.AttemptDuration);
    }

    [Fact]
    public void Retry_exhausted_by_schedule_to_close_is_reported_as_schedule_to_close_timeout()
    {
        var (m, id) = WithActivity(a =>
        {
            a.StartToCloseTimeout = Duration.FromTimeSpan(TimeSpan.FromSeconds(5));
            a.ScheduleToCloseTimeout = Duration.FromTimeSpan(TimeSpan.FromSeconds(5.5));
        });
        m.RecordStepStarted(id, "p", "w", T0);
        var timeout = SingleAlarm(m.TakeChanges(), a => a.StepTimeout is { TimeoutType: (int)TimeoutType.StartToClose });
        m.FireAlarm(timeout, T0.AddSeconds(5)); // sonraki deneme 6. saniyede başlardı > 5.5
        var timedOut = m.TakeChanges().Events.Single(e => e.EventType == EventType.ActivityTaskTimedOut).ActivityTaskTimedOutEventAttributes;
        Assert.Equal(RetryState.Timeout, timedOut.RetryState);
        Assert.Equal(TimeoutType.ScheduleToClose, timedOut.Failure.TimeoutFailureInfo.TimeoutType);
    }

    [Fact]
    public void Redelivered_heartbeat_alarm_does_not_fork_a_second_chain()
    {
        var (m, id) = WithActivity(a => a.HeartbeatTimeout = Duration.FromTimeSpan(TimeSpan.FromSeconds(10)));
        m.RecordStepStarted(id, "p", "w", T0);
        var alarm = SingleAlarm(m.TakeChanges(), a => a.StepTimeout is { TimeoutType: (int)TimeoutType.Heartbeat });
        m.RecordStepHeartbeat(id, null, T0.AddSeconds(5), out _, attempt: 1);
        m.TakeChanges();
        Assert.Equal(FlowOpResult.Ok, m.FireAlarm(alarm, T0.AddSeconds(10))); // 15. saniyeye ertelenir
        m.TakeChanges();
        Assert.Equal(FlowOpResult.Stale, m.FireAlarm(alarm, T0.AddSeconds(10))); // aynı alarm yeniden teslim edildi
        Assert.Empty(m.TakeChanges().Tasks);
    }

    [Fact]
    public void Late_dispatch_of_previous_attempt_cannot_start_the_next_one()
    {
        var (m, id) = WithActivity();
        m.RecordStepStarted(id, "p1", "w", T0, attempt: 1);
        m.FailStep(id, AppFailure(), "w", T0, attempt: 1);
        var retry = SingleAlarm(m.TakeChanges(), a => a.StepRetry is not null);
        m.FireAlarm(retry, T0.AddSeconds(1));
        Assert.Equal(FlowOpResult.Stale, m.RecordStepStarted(id, "p1", "w", T0.AddSeconds(1), attempt: 1));
        Assert.Equal(FlowOpResult.Ok, m.RecordStepStarted(id, "p2", "w", T0.AddSeconds(1), attempt: 2));
    }

    [Fact]
    public void Out_of_range_next_retry_delay_falls_back_to_the_policy()
    {
        var (m, id) = WithActivity();
        m.RecordStepStarted(id, "p", "w", T0);
        var failure = AppFailure();
        failure.ApplicationFailureInfo.NextRetryDelay = new Duration { Seconds = long.MaxValue };
        Assert.Equal(FlowOpResult.Ok, m.FailStep(id, failure, "w", T0));
        Assert.Equal(T0.AddSeconds(1), m.Steps[id].RetryAt.ToDateTimeOffset());
    }

    [Fact]
    public void Heartbeat_timeout_is_capped_by_start_to_close()
    {
        var (m, id) = WithActivity(a =>
        {
            a.StartToCloseTimeout = Duration.FromTimeSpan(TimeSpan.FromSeconds(5));
            a.HeartbeatTimeout = Duration.FromTimeSpan(TimeSpan.FromSeconds(30));
        });
        Assert.Equal(TimeSpan.FromSeconds(5), m.Steps[id].Scheduled.HeartbeatTimeout.ToTimeSpan());
    }

    [Fact]
    public void Invalid_retry_policy_rejects_the_turn()
    {
        var m = FlowMachine.Start(new FlowStartRequest(Realm, "o", "r", "W", "q", null, null, TimeSpan.FromSeconds(10), "c"), Guid.NewGuid(), Guid.NewGuid(), T0);
        m.RecordTurnStarted(m.Info.Turn.ScheduledEventId, "p", "w", T0);
        var command = new Command
        {
            CommandType = CommandType.ScheduleActivityTask,
            ScheduleActivityTaskCommandAttributes = new ScheduleActivityTaskCommandAttributes
            {
                ActivityId = "a1", ActivityType = new ActivityType { Name = "A" }, StartToCloseTimeout = Duration.FromTimeSpan(TimeSpan.FromSeconds(5)),
                RetryPolicy = new RetryPolicy { BackoffCoefficient = 0.5 },
            },
        };
        Assert.Equal(FlowOpResult.Rejected, m.CompleteTurn(m.Info.Turn.StartedEventId, new TurnCompletion([command], "w"), T0));
        Assert.Equal(WorkflowTaskFailedCause.BadScheduleActivityAttributes, m.LastRejection!.Value.Cause);
    }
}
