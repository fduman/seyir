using Microsoft.Extensions.Time.Testing;
using Seyir.Core.Queues;

namespace Seyir.Core.Tests;

/// <summary>İstisna sayan testler süreç geneline bakar: başka testlerle aynı anda koşmasınlar.</summary>
[CollectionDefinition(DisableParallelization = true)]
public sealed class WakeSignalSerialCollection;

/// <summary>
/// <see cref="WakeSignal"/>: kayıpsız bildirim, istisnasız süre dolumu, iptal. Süre dolumu normal yoldur ve hiç
/// <see cref="TimeoutException"/> fırlatmaz.
/// </summary>
[Collection(typeof(WakeSignalSerialCollection))]
public sealed class WakeSignalTests
{
    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(5);

    [Fact]
    public async Task Set_without_waiter_ends_the_next_wait_at_once_and_resets()
    {
        var signal = new WakeSignal();
        var time = new FakeTimeProvider();
        signal.Set();

        Assert.True(await signal.WaitAsync(Wait, time, Ct));

        var next = signal.WaitAsync(Wait, time, Ct);
        Assert.False(next.IsCompleted); // sinyal tüketildi
        time.Advance(Wait);
        Assert.False(await next);
    }

    [Fact]
    public async Task Set_during_wait_returns_true()
    {
        var signal = new WakeSignal();
        var wait = signal.WaitAsync(Wait, new FakeTimeProvider(), Ct);
        Assert.False(wait.IsCompleted);

        signal.Set();

        Assert.True(await wait);
    }

    [Fact]
    public async Task Timeout_returns_false_without_throwing_or_leaving_unobserved_exceptions()
    {
        int timeouts = 0, unobserved = 0;
        void OnFirstChance(object? sender, System.Runtime.ExceptionServices.FirstChanceExceptionEventArgs e)
        {
            if (e.Exception is TimeoutException)
            {
                Interlocked.Increment(ref timeouts);
            }
        }
        void OnUnobserved(object? sender, UnobservedTaskExceptionEventArgs e)
        {
            if (e.Exception.InnerExceptions.Any(x => x is TimeoutException))
            {
                Interlocked.Increment(ref unobserved);
            }
        }
        AppDomain.CurrentDomain.FirstChanceException += OnFirstChance;
        TaskScheduler.UnobservedTaskException += OnUnobserved;
        try
        {
            await TimeOutManyAsync(100);
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
        }
        finally
        {
            AppDomain.CurrentDomain.FirstChanceException -= OnFirstChance;
            TaskScheduler.UnobservedTaskException -= OnUnobserved;
        }
        Assert.Equal(0, Volatile.Read(ref timeouts));
        Assert.Equal(0, Volatile.Read(ref unobserved));
    }

    // Ayrı metot: beklenen görevlere yığından referans kalmasın, GC onları toplayabilsin.
    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.NoInlining)]
    private static async Task TimeOutManyAsync(int count)
    {
        var signal = new WakeSignal();
        var time = new FakeTimeProvider();
        for (int i = 0; i < count; i++)
        {
            var wait = signal.WaitAsync(Wait, time, Ct);
            time.Advance(Wait);
            Assert.False(await wait);
        }
    }

    [Fact]
    public async Task Zero_timeout_returns_false_at_once()
    {
        var signal = new WakeSignal();
        var wait = signal.WaitAsync(TimeSpan.Zero, new FakeTimeProvider(), Ct);
        Assert.True(wait.IsCompletedSuccessfully);
        Assert.False(await wait);
    }

    [Fact]
    public async Task Sub_millisecond_timeout_really_waits_and_is_rounded_up()
    {
        var signal = new WakeSignal();
        var time = new FakeTimeProvider();
        var wait = signal.WaitAsync(TimeSpan.FromMilliseconds(0.4), time, Ct);
        Assert.False(wait.IsCompleted); // 0'a kesilip hemen dönseydi bekleyen döngü uyumadan dönerdi
        time.Advance(TimeSpan.FromMilliseconds(1));
        Assert.False(await wait);

        var longer = signal.WaitAsync(TimeSpan.FromMilliseconds(2.3), time, Ct);
        time.Advance(TimeSpan.FromMilliseconds(2));
        Assert.False(longer.IsCompleted);
        time.Advance(TimeSpan.FromMilliseconds(1));
        Assert.False(await longer);
    }

    [Fact]
    public async Task Infinite_timeout_ends_only_by_notification_or_cancellation()
    {
        var signal = new WakeSignal();
        var time = new FakeTimeProvider();
        var notified = signal.WaitAsync(Timeout.InfiniteTimeSpan, time, Ct);
        time.Advance(TimeSpan.FromDays(365));
        Assert.False(notified.IsCompleted);
        signal.Set();
        Assert.True(await notified);

        using var cts = new CancellationTokenSource();
        var cancelled = signal.WaitAsync(Timeout.InfiniteTimeSpan, time, cts.Token);
        time.Advance(TimeSpan.FromDays(365));
        Assert.False(cancelled.IsCompleted);
        await cts.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await cancelled);
    }

    [Fact]
    public async Task Cancellation_without_notification_throws_operation_canceled()
    {
        var signal = new WakeSignal();
        using var cts = new CancellationTokenSource();
        var wait = signal.WaitAsync(Wait, new FakeTimeProvider(), cts.Token);

        await cts.CancelAsync();

        var error = await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await wait);
        Assert.Equal(cts.Token, error.CancellationToken);
    }

    [Fact]
    public async Task Pending_notification_wins_over_a_cancelled_token()
    {
        var signal = new WakeSignal();
        signal.Set();

        Assert.True(await signal.WaitAsync(Wait, new FakeTimeProvider(), new CancellationToken(canceled: true)));
    }

    [Fact]
    public async Task Cancelled_token_with_zero_timeout_and_no_notification_throws()
    {
        var signal = new WakeSignal();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            await signal.WaitAsync(TimeSpan.Zero, new FakeTimeProvider(), new CancellationToken(canceled: true)));
    }

    /// <summary>
    /// Set ile süre dolumu ya da iptal yarışırken bildirim kaybolmaz: bekleme false dönse ya da iptalle bitse bile
    /// sinyal sonraki beklemeyi hemen bitirir.
    /// </summary>
    [Fact]
    public async Task Notification_racing_with_timeout_or_cancellation_is_never_lost()
    {
        var signal = new WakeSignal();
        for (int i = 0; i < 2000; i++)
        {
            using var cts = new CancellationTokenSource();
            var wait = signal.WaitAsync(TimeSpan.FromMilliseconds(1), TimeProvider.System, cts.Token).AsTask();
            var racer = (i % 2) == 0 ? Task.Run(() => cts.Cancel(), Ct) : Task.Delay(1, Ct);
            var setter = Task.Run(signal.Set, Ct);
            await Task.WhenAll(racer, setter);
            bool woke;
            try
            {
                woke = await wait;
            }
            catch (OperationCanceledException)
            {
                woke = false;
            }
            if (!woke)
            {
                // Bildirim bu beklemeye ulaşmadıysa saklı kalmalı.
                Assert.True(await signal.WaitAsync(TimeSpan.Zero, TimeProvider.System, Ct), $"tur {i}: bildirim kayboldu");
            }
        }
    }
}
