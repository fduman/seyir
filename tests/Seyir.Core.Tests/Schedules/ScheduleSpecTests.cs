using Google.Protobuf.WellKnownTypes;
using Seyir.Core.Schedules;
using Temporalio.Api.Schedule.V1;
using Range = Temporalio.Api.Schedule.V1.Range;

namespace Seyir.Core.Tests.Schedules;

/// <summary>Temporal'ın spec_test.go ve calendar_test.go vakalarının portu (aynı girdiler, aynı beklenen anlar).</summary>
public sealed class ScheduleSpecTests
{
    private static readonly TimeZoneInfo Pacific = TimeZoneInfo.FindSystemTimeZoneById("America/Los_Angeles");

    private static DateTimeOffset Utc(int y, int mo, int d, int h, int mi, int s, int ms = 0) => new(y, mo, d, h, mi, s, ms, TimeSpan.Zero);

    private static long Unix(DateTimeOffset t) => t.ToUnixTimeSeconds();

    private static long InPacific(int y, int mo, int d, int h, int mi, int s) => Zones.Unix(y, mo, d, h, mi, s, Pacific);

    private static Duration D(TimeSpan t) => Duration.FromTimeSpan(t);

    private static IntervalSpec Every(TimeSpan every, TimeSpan? phase = null) => new() { Interval = D(every), Phase = phase is { } p ? D(p) : null };

    /// <summary>Jitter'sız sıra: her adımda nominal = sonraki.</summary>
    private static void CheckRaw(ScheduleSpec spec, DateTimeOffset start, params DateTimeOffset[] expected) =>
        CheckFull("", spec, start, [.. expected.Select(e => (DateTimeOffset?)e)]);

    private static void CheckFull(string seed, ScheduleSpec spec, DateTimeOffset start, params DateTimeOffset?[] expected)
    {
        var compiled = CompiledScheduleSpec.Compile(spec);
        foreach (var exp in expected)
        {
            var result = compiled.GetNextTime(seed, start);
            if (exp is null)
            {
                Assert.Null(result);
                break;
            }
            Assert.NotNull(result);
            Assert.Equal(exp.Value, result.Value.Next);
            start = result.Value.Next;
        }
    }

    [Fact]
    public void Canonicalize_parses_calendars_and_cron_and_fills_defaults()
    {
        Assert.Equal(new ScheduleSpec(), CompiledScheduleSpec.Compile(new ScheduleSpec()).Canonical);
        Assert.Equal(new ScheduleSpec { Interval = { Every(TimeSpan.FromHours(43)) } },
            CompiledScheduleSpec.Compile(new ScheduleSpec { CronString = { "@every 43h" } }).Canonical);

        Assert.Throws<ScheduleSpecException>(() => CompiledScheduleSpec.Compile(new ScheduleSpec { Interval = { Every(TimeSpan.FromHours(-43)) } }));
        Assert.Throws<ScheduleSpecException>(() =>
            CompiledScheduleSpec.Compile(new ScheduleSpec { Interval = { Every(TimeSpan.FromHours(3), TimeSpan.FromHours(4)) } }));

        foreach (var bad in new[]
                 {
                     new StructuredCalendarSpec { Second = { new Range { Start = 100 } } },
                     new StructuredCalendarSpec { Second = { new Range { Start = -3 } } },
                     new StructuredCalendarSpec { Second = { new Range { Start = 30, End = 60 } } },
                     new StructuredCalendarSpec { Second = { new Range { Start = 30, End = 40, Step = -3 } } },
                     new StructuredCalendarSpec { Minute = { new Range { Start = 60 } } },
                     new StructuredCalendarSpec { Hour = { new Range { Start = 0, End = 24 } } },
                     new StructuredCalendarSpec { Hour = { new Range { Start = 24, End = 26 } } },
                     new StructuredCalendarSpec { Hour = { new Range { Start = 16, End = 12 } } },
                     new StructuredCalendarSpec { DayOfMonth = { new Range { Start = 0 } } },
                     new StructuredCalendarSpec { DayOfMonth = { new Range { End = 33 } } },
                     new StructuredCalendarSpec { Month = { new Range { Start = 0 } } },
                     new StructuredCalendarSpec { Month = { new Range { End = 13 } } },
                     new StructuredCalendarSpec { DayOfWeek = { new Range { Start = 7 } } },
                     new StructuredCalendarSpec { DayOfWeek = { new Range { Start = 6, End = 7 } } },
                     new StructuredCalendarSpec { Year = { new Range { Start = 1999 } } },
                     new StructuredCalendarSpec { Year = { new Range { Start = 2112 } } },
                 })
        {
            Assert.Throws<ScheduleSpecException>(() => CompiledScheduleSpec.Compile(new ScheduleSpec { StructuredCalendar = { bad } }));
        }

        var structured = new StructuredCalendarSpec
        {
            Second = { new Range { Start = 0 } },
            Minute = { new Range { Start = 23 } },
            Hour = { new Range { Start = 5 }, new Range { Start = 7 } },
            DayOfMonth = { new Range { Start = 1, End = 31 } },
            Month = { new Range { Start = 1, End = 12 } },
            DayOfWeek = { new Range { Start = 0, End = 6 } },
        };
        Assert.Equal(new ScheduleSpec { StructuredCalendar = { structured } },
            CompiledScheduleSpec.Compile(new ScheduleSpec { Calendar = { new CalendarSpec { Hour = "5,7", Minute = "23" } } }).Canonical);

        var start = Timestamp.FromDateTimeOffset(Utc(2022, 3, 23, 0, 0, 0));
        Assert.Equal(new ScheduleSpec { StructuredCalendar = { structured }, Jitter = D(TimeSpan.FromMinutes(5)), StartTime = start, TimezoneName = "Europe/London" },
            CompiledScheduleSpec.Compile(new ScheduleSpec
            {
                CronString = { "23 5,7 * * *" }, Jitter = D(TimeSpan.FromMinutes(5)), StartTime = start, TimezoneName = "Europe/London",
            }).Canonical);
        Assert.Equal(new ScheduleSpec { StructuredCalendar = { structured }, TimezoneName = "Europe/London" },
            CompiledScheduleSpec.Compile(new ScheduleSpec { CronString = { "CRON_TZ=Europe/London 23 5,7 * * *" }, TimezoneName = "Europe/London" }).Canonical);

        Assert.Throws<ScheduleSpecException>(() => CompiledScheduleSpec.Compile(new ScheduleSpec
        {
            CronString = { "CRON_TZ=America/New_York 23 5,7 * * *" }, TimezoneName = "Europe/London",
        }));
        Assert.Throws<ScheduleSpecException>(() => CompiledScheduleSpec.Compile(new ScheduleSpec
        {
            CronString = { "CRON_TZ=Europe/London 23 5,7 * * *", "CRON_TZ=America/New_York 23 5,7 * * *" },
        }));
        Assert.Throws<ScheduleSpecException>(() => CompiledScheduleSpec.Compile(new ScheduleSpec
        {
            CronString = { "CRON_TZ=Europe/London 23 5,7 * * *", "23 5,7 * * *" },
        }));
        Assert.Throws<ScheduleSpecException>(() => CompiledScheduleSpec.Compile(new ScheduleSpec
        {
            CronString = { "23 5,7 * * *", "CRON_TZ=Europe/London 23 5,7 * * *" },
        }));
    }

    [Fact]
    public void Intervals()
    {
        CheckRaw(new ScheduleSpec { Interval = { Every(TimeSpan.FromMinutes(90)) } },
            Utc(2022, 3, 23, 12, 53, 2), Utc(2022, 3, 23, 13, 30, 0), Utc(2022, 3, 23, 15, 0, 0), Utc(2022, 3, 23, 16, 30, 0), Utc(2022, 3, 23, 18, 0, 0));
        var phase = TimeSpan.FromMinutes(5) + TimeSpan.FromSeconds(44);
        CheckRaw(new ScheduleSpec { Interval = { Every(TimeSpan.FromMinutes(90), phase) } },
            Utc(2022, 3, 23, 12, 53, 2), Utc(2022, 3, 23, 13, 35, 44), Utc(2022, 3, 23, 15, 5, 44), Utc(2022, 3, 23, 16, 35, 44), Utc(2022, 3, 23, 18, 5, 44));
        CheckRaw(new ScheduleSpec
            {
                Interval = { Every(TimeSpan.FromMinutes(90), phase), Every(TimeSpan.FromMinutes(157), TimeSpan.FromMinutes(22) + TimeSpan.FromSeconds(11)) },
            },
            Utc(2022, 3, 23, 12, 53, 2), Utc(2022, 3, 23, 13, 35, 44), Utc(2022, 3, 23, 15, 5, 44), Utc(2022, 3, 23, 15, 26, 11),
            Utc(2022, 3, 23, 16, 35, 44), Utc(2022, 3, 23, 18, 3, 11), Utc(2022, 3, 23, 18, 5, 44), Utc(2022, 3, 23, 19, 35, 44));
    }

    [Fact]
    public void Calendars_cron_and_mixed()
    {
        CheckRaw(new ScheduleSpec { Calendar = { new CalendarSpec { Hour = "5,7", Minute = "23" } } },
            Utc(2022, 3, 23, 3, 0, 0), Utc(2022, 3, 23, 5, 23, 0), Utc(2022, 3, 23, 7, 23, 0), Utc(2022, 3, 24, 5, 23, 0), Utc(2022, 3, 24, 7, 23, 0));
        DateTimeOffset[] both =
        [
            Utc(2022, 3, 23, 5, 23, 0), Utc(2022, 3, 23, 7, 23, 0), Utc(2022, 3, 23, 11, 55, 0), Utc(2022, 3, 23, 13, 55, 0),
            Utc(2022, 3, 24, 5, 23, 0), Utc(2022, 3, 24, 7, 23, 0), Utc(2022, 3, 24, 11, 55, 0), Utc(2022, 3, 24, 13, 55, 0),
        ];
        CheckRaw(new ScheduleSpec
        {
            Calendar = { new CalendarSpec { Hour = "5,7", Minute = "23" }, new CalendarSpec { Hour = "11,13", Minute = "55" } },
        }, Utc(2022, 3, 23, 3, 0, 0), both);
        CheckRaw(new ScheduleSpec { Calendar = { new CalendarSpec { Hour = "5,7", Minute = "23" } }, CronString = { "55 11,13 * * *" } },
            Utc(2022, 3, 23, 3, 0, 0), both);
        CheckRaw(new ScheduleSpec
            {
                Calendar = { new CalendarSpec { Hour = "11,13", Minute = "55" } },
                Interval = { Every(TimeSpan.FromMinutes(90), TimeSpan.FromMinutes(7)) },
            },
            Utc(2022, 3, 23, 10, 0, 0), Utc(2022, 3, 23, 10, 37, 0), Utc(2022, 3, 23, 11, 55, 0), Utc(2022, 3, 23, 12, 7, 0),
            Utc(2022, 3, 23, 13, 37, 0), Utc(2022, 3, 23, 13, 55, 0), Utc(2022, 3, 23, 15, 7, 0));
    }

    [Fact]
    public void Excludes_start_end_and_jitter_match_temporal()
    {
#pragma warning disable CS0612
        CheckFull("", new ScheduleSpec
            {
                Interval = { Every(TimeSpan.FromMinutes(90)) },
                ExcludeCalendar = { new CalendarSpec { Hour = "12-14", Minute = "*", Second = "*" } },
                Jitter = D(TimeSpan.FromSeconds(1)),
            },
            Utc(2022, 3, 23, 8, 0, 0), Utc(2022, 3, 23, 9, 0, 0, 235), Utc(2022, 3, 23, 10, 30, 0, 139), Utc(2022, 3, 23, 15, 0, 0, 89),
            Utc(2022, 3, 23, 16, 30, 0, 687));
        var all = CompiledScheduleSpec.Compile(new ScheduleSpec
        {
            Interval = { Every(TimeSpan.FromDays(7)) },
            ExcludeCalendar = { new CalendarSpec { Second = "*", Minute = "*", Hour = "*" } },
        });
#pragma warning restore CS0612
        Assert.Null(all.GetNextTime("", Utc(2022, 3, 23, 12, 53, 2)));

        CheckFull("", new ScheduleSpec
            {
                Interval = { Every(TimeSpan.FromMinutes(90)) },
                StartTime = Timestamp.FromDateTimeOffset(Utc(2022, 3, 23, 12, 0, 0)),
                Jitter = D(TimeSpan.FromSeconds(1)),
            },
            Utc(2022, 3, 23, 8, 0, 0), Utc(2022, 3, 23, 12, 0, 0, 162), Utc(2022, 3, 23, 13, 30, 0, 587), Utc(2022, 3, 23, 15, 0, 0, 89));
        CheckFull("", new ScheduleSpec
            {
                Interval = { Every(TimeSpan.FromHours(1)) },
                StartTime = Timestamp.FromDateTimeOffset(Utc(2022, 3, 23, 12, 0, 0, 456)),
            },
            Utc(2022, 3, 23, 12, 0, 0, 123), Utc(2022, 3, 23, 13, 0, 0));
        CheckFull("", new ScheduleSpec
            {
                Interval = { Every(TimeSpan.FromMinutes(90)) },
                EndTime = Timestamp.FromDateTimeOffset(Utc(2022, 3, 23, 14, 0, 0)),
                Jitter = D(TimeSpan.FromSeconds(1)),
            },
            Utc(2022, 3, 23, 11, 0, 0), Utc(2022, 3, 23, 12, 0, 0, 162), Utc(2022, 3, 23, 13, 30, 0, 587), null);
        CheckFull("", new ScheduleSpec { Interval = { Every(TimeSpan.FromMinutes(90)) }, Jitter = D(TimeSpan.FromHours(24)) },
            Utc(2022, 3, 23, 11, 0, 0), Utc(2022, 3, 23, 12, 14, 36, 524), Utc(2022, 3, 23, 14, 22, 54, 562), Utc(2022, 3, 23, 15, 8, 3, 724));

        var once = new CalendarSpec { Hour = "13", Minute = "55", DayOfMonth = "7", Month = "4", Year = "2022" };
        CheckFull("", new ScheduleSpec { Calendar = { once } }, Utc(2022, 3, 23, 11, 0, 0), Utc(2022, 4, 7, 13, 55, 0));
        CheckFull("", new ScheduleSpec { Calendar = { once }, Jitter = D(TimeSpan.FromHours(1)) }, Utc(2022, 3, 23, 11, 0, 0), Utc(2022, 4, 7, 13, 57, 26, 927));

        var daily = new ScheduleSpec { Interval = { Every(TimeSpan.FromHours(24)) }, Jitter = D(TimeSpan.FromHours(1)) };
        CheckFull("", daily, Utc(2022, 3, 23, 11, 0, 0), Utc(2022, 3, 24, 0, 35, 24, 276));
        CheckFull("seed-1", daily, Utc(2022, 3, 23, 11, 0, 0), Utc(2022, 3, 24, 0, 6, 12, 519));
        CheckFull("seed-2", daily, Utc(2022, 3, 23, 11, 0, 0), Utc(2022, 3, 24, 0, 39, 16, 922));
    }

    [Fact]
    public void Over_excluded_spec_hits_the_limit_or_ends()
    {
        var calendar = new CalendarSpec { Second = "*", Minute = "*", Hour = "*" };
        var start = Utc(2022, 3, 23, 12, 0, 0);
#pragma warning disable CS0612
        var bounded = CompiledScheduleSpec.Compile(new ScheduleSpec
        {
            Calendar = { calendar }, ExcludeCalendar = { calendar }, EndTime = Timestamp.FromDateTimeOffset(start.AddSeconds(30)),
        });
        Assert.Null(bounded.GetNextTime("", start));
        var resolves = CompiledScheduleSpec.Compile(new ScheduleSpec
        {
            Calendar = { calendar }, ExcludeCalendar = { new CalendarSpec { Second = "0-58", Minute = "*", Hour = "*" } },
        });
#pragma warning restore CS0612
        Assert.Equal(59, resolves.GetNextTime("", start)!.Value.Nominal.Second);
    }

    // ------------------------------------------------------------------ calendar_test.go

    private static ScheduleCalendar Calendar(CalendarSpec spec, TimeZoneInfo tz) => new(ScheduleCalendar.Parse(spec), tz);

    [Fact]
    public void Calendar_matches()
    {
        var midnight = Calendar(new CalendarSpec(), TimeZoneInfo.Utc);
        Assert.True(midnight.Matches(Unix(Utc(2022, 3, 17, 0, 0, 0))));
        Assert.True(midnight.Matches(Unix(Utc(2022, 3, 18, 0, 0, 0))));
        Assert.False(midnight.Matches(Unix(Utc(2022, 3, 18, 5, 15, 0))));
        Assert.False(midnight.Matches(InPacific(2022, 3, 17, 0, 0, 0)));
        Assert.True(midnight.Matches(InPacific(2022, 3, 17, 17, 0, 0)));

        var cc = Calendar(new CalendarSpec { Minute = "5,9", Hour = "*/2" }, TimeZoneInfo.Utc);
        Assert.True(cc.Matches(Unix(Utc(2022, 3, 17, 14, 5, 0))));
        Assert.False(cc.Matches(Unix(Utc(2022, 3, 17, 14, 5, 33))));
        Assert.False(cc.Matches(Unix(Utc(2022, 3, 17, 14, 15, 0))));
        Assert.True(cc.Matches(InPacific(2022, 3, 18, 3, 9, 0)));
        Assert.False(cc.Matches(Unix(Utc(2022, 3, 18, 3, 9, 0))));

        cc = Calendar(new CalendarSpec { Second = "55", Minute = "55", Hour = "5", DayOfWeek = "wed-thurs", DayOfMonth = "2/2" }, Pacific);
        Assert.False(cc.Matches(InPacific(2022, 3, 9, 5, 55, 55)));
        Assert.True(cc.Matches(InPacific(2022, 3, 10, 5, 55, 55)));
        Assert.False(cc.Matches(InPacific(2022, 3, 14, 5, 55, 55)));
        Assert.True(cc.Matches(InPacific(2022, 3, 16, 5, 55, 55)));
        Assert.False(cc.Matches(InPacific(2022, 2, 9, 5, 55, 55)));
        Assert.True(cc.Matches(InPacific(2022, 2, 10, 5, 55, 55)));
        Assert.False(cc.Matches(InPacific(2022, 2, 10, 1, 55, 55)));
        Assert.True(cc.Matches(Unix(Utc(2022, 3, 10, 13, 55, 55))));
        Assert.False(cc.Matches(Unix(Utc(2022, 3, 16, 13, 55, 55))));
        Assert.True(cc.Matches(Unix(Utc(2022, 3, 16, 12, 55, 55))));

        foreach (string dow in new[] { "0", "7", "sun", "*", "0-3", "5-7", "5-7/2", "6-7", "2-7/5", "0-7/7", "0/7" })
        {
            Assert.True(Calendar(new CalendarSpec { DayOfWeek = dow }, TimeZoneInfo.Utc).Matches(Unix(Utc(2022, 3, 6, 0, 0, 0))), dow);
        }
        foreach (string dow in new[] { "*", "5-7", "6-7", "2/4", "2-7/4" })
        {
            Assert.True(Calendar(new CalendarSpec { DayOfWeek = dow }, TimeZoneInfo.Utc).Matches(Unix(Utc(2022, 3, 5, 0, 0, 0))), dow);
        }
        foreach (string dow in new[] { "0", "7", "sun", "5-7", "5-7/2", "6-7", "2-7/5", "0-7/7", "0/7" })
        {
            Assert.False(Calendar(new CalendarSpec { DayOfWeek = dow }, TimeZoneInfo.Utc).Matches(Unix(Utc(2022, 3, 7, 0, 0, 0))), dow);
        }
    }

    [Fact]
    public void Cron_strings_become_structured_calendars()
    {
        var (cal, iv, tz) = ScheduleCalendar.ParseCron("5,9 */2 * * *");
        Assert.Equal(new StructuredCalendarSpec
        {
            Second = { new Range { Start = 0 } },
            Minute = { new Range { Start = 5 }, new Range { Start = 9 } },
            Hour = { new Range { Start = 0, End = 23, Step = 2 } },
            DayOfMonth = { new Range { Start = 1, End = 31 } },
            Month = { new Range { Start = 1, End = 12 } },
            DayOfWeek = { new Range { Start = 0, End = 6 } },
        }, cal);
        Assert.Null(iv);
        Assert.Empty(tz);

        Assert.Contains("Year is not in range", Assert.Throws<ScheduleSpecException>(() => ScheduleCalendar.ParseCron("0 1 2 3 4 1999")).Message,
            StringComparison.Ordinal);

        (cal, iv, tz) = ScheduleCalendar.ParseCron("CRON_TZ=America/Los_Angeles 55 55,57 5 2/2 * wed-thurs *  # explanation");
        Assert.Equal(new StructuredCalendarSpec
        {
            Second = { new Range { Start = 55 } },
            Minute = { new Range { Start = 55 }, new Range { Start = 57 } },
            Hour = { new Range { Start = 5 } },
            DayOfMonth = { new Range { Start = 2, End = 31, Step = 2 } },
            Month = { new Range { Start = 1, End = 12 } },
            DayOfWeek = { new Range { Start = 3, End = 4 } },
            Comment = "explanation",
        }, cal);
        Assert.Null(iv);
        Assert.Equal("America/Los_Angeles", tz);

        (cal, _, _) = ScheduleCalendar.ParseCron("@monthly");
        Assert.Equal(new StructuredCalendarSpec
        {
            Second = { new Range { Start = 0 } },
            Minute = { new Range { Start = 0 } },
            Hour = { new Range { Start = 0 } },
            DayOfMonth = { new Range { Start = 1 } },
            Month = { new Range { Start = 1, End = 12 } },
            DayOfWeek = { new Range { Start = 0, End = 6 } },
        }, cal);

        (cal, iv, _) = ScheduleCalendar.ParseCron("@every 5d");
        Assert.Null(cal);
        Assert.Equal(Every(TimeSpan.FromDays(5)), iv);
        (_, iv, _) = ScheduleCalendar.ParseCron("@every 5h/45m");
        Assert.Equal(Every(TimeSpan.FromHours(5), TimeSpan.FromMinutes(45)), iv);

        // Temporal'ın Python testi: "0 12 * * MON" Describe'da bu takvim olarak döner.
        (cal, _, _) = ScheduleCalendar.ParseCron("0 12 * * MON");
        Assert.Equal(new StructuredCalendarSpec
        {
            Second = { new Range { Start = 0 } },
            Minute = { new Range { Start = 0 } },
            Hour = { new Range { Start = 12 } },
            DayOfMonth = { new Range { Start = 1, End = 31 } },
            Month = { new Range { Start = 1, End = 12 } },
            DayOfWeek = { new Range { Start = 1 } },
        }, cal);
    }

    [Fact]
    public void Calendar_next_basic()
    {
        var cc = Calendar(new CalendarSpec { Second = "55", Minute = "55", Hour = "5", DayOfWeek = "wed-thurs", DayOfMonth = "2/2" }, Pacific);
        Assert.Equal(InPacific(2022, 3, 2, 5, 55, 55), cc.Next(InPacific(2022, 3, 2, 5, 55, 33)));
        Assert.Equal(InPacific(2022, 3, 2, 5, 55, 55), cc.Next(InPacific(2022, 3, 2, 5, 33, 33)));
        Assert.Equal(InPacific(2022, 3, 2, 5, 55, 55), cc.Next(InPacific(2022, 3, 2, 3, 33, 33)));
        Assert.Equal(InPacific(2022, 3, 2, 5, 55, 55), cc.Next(InPacific(2022, 3, 1, 1, 11, 11)));
        Assert.Equal(InPacific(2022, 3, 10, 5, 55, 55), cc.Next(InPacific(2022, 3, 2, 5, 55, 55)));
        Assert.Equal(InPacific(2022, 3, 16, 5, 55, 55), cc.Next(InPacific(2022, 3, 10, 5, 55, 55)));
    }

    [Fact]
    public void Nonexistent_local_time_falls_to_the_previous_hour_like_go()
    {
        Assert.Equal(InPacific(2022, 3, 13, 1, 33, 33), InPacific(2022, 3, 13, 2, 33, 33));
    }

    private static void CheckSequence(string cron, long start, params long[] expected)
    {
        var (structured, _, tzName) = ScheduleCalendar.ParseCron(cron);
        var cc = new ScheduleCalendar(structured!, TimeZoneInfo.FindSystemTimeZoneById(tzName));
        foreach (long exp in expected)
        {
            long next = cc.Next(start)!.Value;
            Assert.Equal(exp, next);
            for (long ts = start; ts < next; ts += 61)
            {
                Assert.Equal(exp, cc.Next(ts));
            }
            start = next;
        }
    }

    [Fact]
    public void Calendar_next_across_dst()
    {
        CheckSequence("CRON_TZ=America/Los_Angeles 33 33 2 * * * *", InPacific(2022, 3, 11, 20, 0, 0),
            InPacific(2022, 3, 12, 2, 33, 33), InPacific(2022, 3, 14, 2, 33, 33)); // 13 Mart'ta 2:33:33 yok
        CheckSequence("CRON_TZ=America/Los_Angeles 33 33,44 1 * * * *", InPacific(2021, 11, 7, 0, 15, 15),
            InPacific(2021, 11, 7, 1, 33, 33), InPacific(2021, 11, 7, 1, 44, 33),
            InPacific(2021, 11, 7, 1, 33, 33) + 3600, InPacific(2021, 11, 7, 1, 44, 33) + 3600, // 7 Kasım'da iki 1:33:33
            InPacific(2021, 11, 8, 1, 33, 33));

        var london = TimeZoneInfo.FindSystemTimeZoneById("Europe/London");
        var cc = Calendar(new CalendarSpec { Second = "0", Minute = "1", Hour = "0", DayOfMonth = "2", Month = "Jan", DayOfWeek = "Sun" }, london);
        Assert.Equal(Zones.Unix(2005, 1, 2, 0, 1, 0, london), cc.Next(Zones.Unix(2004, 1, 1, 0, 0, 5, london)));
        Assert.Equal(Zones.Unix(2005, 1, 2, 0, 1, 0, london), cc.Next(Zones.Unix(2004, 10, 31, 1, 7, 3, london)));
    }

    [Theory]
    [InlineData("133", "Test is not in range [0-59]")]
    [InlineData("13,18,44,", "Test is not in range")]
    [InlineData("18-13", "End is before Start")]
    [InlineData("1,3,18-13", "End is before Start")]
    [InlineData("2/3/5", "too many slashes")]
    public void Bad_ranges_are_rejected(string text, string error)
    {
        var ex = Assert.Throws<ScheduleSpecException>(() => ScheduleCalendar.Parse(new CalendarSpec { Second = text }));
        Assert.Contains(error.Replace("Test", "Second", StringComparison.Ordinal), ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void Ranges_parse_like_temporal()
    {
        static IEnumerable<Range> DayOfWeek(string s) => ScheduleCalendar.Parse(new CalendarSpec { DayOfWeek = s }).DayOfWeek;
        static IEnumerable<Range> Minute(string s) => ScheduleCalendar.Parse(new CalendarSpec { Minute = s }).Minute;
        Assert.Equal([new Range { Start = 13 }], Minute("13"));
        Assert.Equal([new Range { Start = 13 }, new Range { Start = 18 }, new Range { Start = 44 }], Minute("13,18,44"));
        Assert.Equal([new Range { Start = 13, End = 18 }], Minute("13-18"));
        Assert.Equal([new Range { Start = 0, End = 59, Step = 3 }], Minute("*/3"));
        Assert.Equal([new Range { Start = 2, End = 59, Step = 3 }], Minute("2/3"));
        Assert.Equal([new Range { Start = 2, End = 6, Step = 4 }, new Range { Start = 7, End = 8 }], Minute("2-6/4,7-8"));
        Assert.Equal([new Range { Start = 9 }], ScheduleCalendar.Parse(new CalendarSpec { Month = "Sept" }).Month);
        Assert.Equal([new Range { Start = 1, End = 5 }], DayOfWeek("mon-Friday"));
        Assert.Throws<ScheduleSpecException>(() => DayOfWeek("Fri-Tues"));
        Assert.Throws<ScheduleSpecException>(() => DayOfWeek("1-5-7"));
        Assert.Throws<ScheduleSpecException>(() => DayOfWeek("monday-"));
        Assert.Empty(ScheduleCalendar.Parse(new CalendarSpec()).Year); // yıl: hepsi boş liste
    }

    [Fact]
    public void Days_in_month()
    {
        Assert.Equal(28, ScheduleCalendar.DaysInMonth(2, 2022));
        Assert.Equal(29, ScheduleCalendar.DaysInMonth(2, 2024));
        Assert.Equal(29, ScheduleCalendar.DaysInMonth(2, 2000));
        Assert.Equal(28, ScheduleCalendar.DaysInMonth(2, 2100));
        int[] expected = [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
        for (int m = 1; m <= 12; m++)
        {
            Assert.Equal(expected[m - 1], ScheduleCalendar.DaysInMonth(m, 2022));
        }
    }

    [Fact]
    public void Durations_parse_go_style_with_days()
    {
        Assert.Equal(TimeSpan.FromDays(5), ScheduleCalendar.ParseDuration("5d"));
        Assert.Equal(TimeSpan.FromMinutes(90), ScheduleCalendar.ParseDuration("1h30m"));
        Assert.Equal(TimeSpan.FromMinutes(90), ScheduleCalendar.ParseDuration("1.5h"));
        Assert.Throws<ScheduleSpecException>(() => ScheduleCalendar.ParseDuration("5x"));
    }

    // ------------------------------------------------------------------ Go'dan üretilmiş beklenen değerler (go1.24)

    [Theory]
    [InlineData(25, 3118436904u)]
    [InlineData(40, 747738409u)]
    [InlineData(41, 4193485880u)]
    [InlineData(100, 682500367u)]
    public void Farmhash_long_inputs_match_go(int length, uint expected)
    {
        var bytes = new byte[length];
        for (int i = 0; i < length; i++)
        {
            bytes[i] = (byte)(i * 7 + 3);
        }
        Assert.Equal(expected, FarmHash.Fingerprint32(bytes));
    }

    [Theory]
    [InlineData("Europe/Berlin", 2022, 3, 27, 2, 30, 1648344600L)]
    [InlineData("Europe/Berlin", 2022, 10, 30, 2, 30, 1667093400L)]
    [InlineData("Australia/Sydney", 2022, 10, 2, 2, 30, 1664641800L)]
    [InlineData("Australia/Sydney", 2022, 4, 3, 2, 30, 1648917000L)]
    [InlineData("Australia/Lord_Howe", 2022, 10, 2, 2, 15, 1664639100L)]
    [InlineData("Australia/Lord_Howe", 2022, 4, 3, 1, 45, 1648912500L)]
    [InlineData("Europe/London", 2022, 3, 27, 1, 30, 1648344600L)]
    [InlineData("Europe/London", 2022, 10, 30, 1, 30, 1667093400L)]
    [InlineData("America/Los_Angeles", 2022, 3, 13, 2, 30, 1647163800L)]
    [InlineData("America/Los_Angeles", 2022, 11, 6, 1, 30, 1667723400L)]
    [InlineData("America/Sao_Paulo", 2018, 11, 4, 0, 30, 1541298600L)]
    [InlineData("America/Sao_Paulo", 2019, 2, 16, 23, 30, 1550367000L)]
    public void Skipped_and_repeated_local_times_resolve_like_go_time_date(string zone, int y, int mo, int d, int h, int mi, long expected)
    {
        Assert.Equal(expected, Zones.Unix(y, mo, d, h, mi, 0, TimeZoneInfo.FindSystemTimeZoneById(zone)));
    }

    [Fact]
    public void Calendar_next_in_eastern_zones_matches_temporal()
    {
        var berlin = Calendar(new CalendarSpec { Minute = "*/30", Hour = "*" }, TimeZoneInfo.FindSystemTimeZoneById("Europe/Berlin"));
        long t = Zones.Unix(2022, 10, 30, 0, 50, 0, TimeZoneInfo.FindSystemTimeZoneById("Europe/Berlin"));
        // Temporal (Go) tekrarlanan saatte 02:30 CEST ve 02:00 CET'i atlar; aynı sıra.
        foreach (long expected in new[] { 1667084400L, 1667086200L, 1667088000L, 1667093400L, 1667095200L, 1667097000L, 1667098800L, 1667100600L })
        {
            t = berlin.Next(t)!.Value;
            Assert.Equal(expected, t);
        }
        var lordHowe = TimeZoneInfo.FindSystemTimeZoneById("Australia/Lord_Howe");
        var cc = Calendar(new CalendarSpec { Minute = "15", Hour = "2" }, lordHowe);
        t = Zones.Unix(2022, 10, 1, 12, 0, 0, lordHowe);
        foreach (long expected in new[] { 1664639100L, 1664723700L, 1664810100L }) // 30 dk'lık atlamada 02:15 → 02:45
        {
            t = cc.Next(t)!.Value;
            Assert.Equal(expected, t);
        }
    }

    [Fact]
    public void Day_of_week_one_to_seven_matches_temporal_parity()
    {
        // Temporal'da "1-7" (ve "mon-7") Pazar'ı içermez: 1-6 olur. Birebir uyum için aynı.
        Assert.Equal([new Range { Start = 1, End = 6 }], ScheduleCalendar.Parse(new CalendarSpec { DayOfWeek = "1-7" }).DayOfWeek);
    }

    [Fact]
    public void Unvalidated_exclude_ranges_are_clamped_and_bad_durations_rejected()
    {
        var spec = new ScheduleSpec
        {
            Interval = { Every(TimeSpan.FromHours(1)) },
            ExcludeStructuredCalendar = { new StructuredCalendarSpec { Year = { new Range { Start = int.MinValue, End = int.MaxValue } } } },
        };
        Assert.NotNull(CompiledScheduleSpec.Compile(spec));
        Assert.Throws<ScheduleSpecException>(() => CompiledScheduleSpec.Compile(new ScheduleSpec
        {
            Interval = { new IntervalSpec { Interval = new Duration { Seconds = 60, Nanos = -5 } } },
        }));
        Assert.Throws<ScheduleSpecException>(() => CompiledScheduleSpec.Compile(new ScheduleSpec { TimezoneName = "Local" }));
        Assert.Throws<ScheduleSpecException>(() => ScheduleCalendar.ParseDuration("-"));
        Assert.Null(ScheduleCalendar.ParseCron("@every 5m/").Interval!.Phase);
    }
}
