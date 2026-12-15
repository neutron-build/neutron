package scheduler

import (
	"encoding/json"
	"flag"
	"os"
	"strings"
	"testing"
	"time"

	cron "github.com/robfig/cron/v3"
)

// The golden table in contracts/schedule is shared with the other SDKs, so
// they agree on every occurrence, DST cases included. Expected values are
// recorded from Go with
//
//	go test ./neutronjobs/scheduler -run TestCronGolden -update-golden
//
// and every DST case is also pinned by a hand-written test below, so the
// recording cannot quietly bless a wrong answer.
const goldenPath = "../../../contracts/schedule/golden.json"

var updateGolden = flag.Bool("update-golden", false, "rewrite expected occurrences in contracts/schedule/golden.json")

type goldenFile struct {
	Version int          `json:"version"`
	Cases   []goldenCase `json:"cases"`
}

type goldenCase struct {
	Name string   `json:"name"`
	Spec string   `json:"spec"`
	Zone string   `json:"zone"`
	From string   `json:"from"`
	Rule string   `json:"rule"`
	Next []string `json:"next"`
}

const goldenCount = 4

func TestCronGolden(t *testing.T) {
	data, err := os.ReadFile(goldenPath)
	if err != nil {
		t.Fatalf("read golden: %v", err)
	}
	var g goldenFile
	if err := json.Unmarshal(data, &g); err != nil {
		t.Fatalf("parse golden: %v", err)
	}
	if len(g.Cases) == 0 {
		t.Fatal("golden file has no cases")
	}
	for i := range g.Cases {
		gc := &g.Cases[i]
		t.Run(gc.Name, func(t *testing.T) {
			loc := mustZone(t, gc.Zone)
			sched, err := Cron(gc.Spec, InLocation(loc))
			if err != nil {
				t.Fatalf("Cron(%q): %v", gc.Spec, err)
			}
			from, err := time.Parse(time.RFC3339, gc.From)
			if err != nil {
				t.Fatalf("from: %v", err)
			}
			got := make([]string, 0, goldenCount)
			for at := from; len(got) < goldenCount; {
				at = sched.Next(at)
				got = append(got, at.UTC().Format(time.RFC3339))
			}
			if *updateGolden {
				gc.Next = got
				return
			}
			if strings.Join(got, " ") != strings.Join(gc.Next, " ") {
				t.Fatalf("%s (%s from %s)\n got  %v\n want %v", gc.Rule, gc.Spec, gc.From, got, gc.Next)
			}
		})
	}
	if *updateGolden {
		out, err := json.MarshalIndent(g, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(goldenPath, append(out, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func mustZone(t *testing.T, name string) *time.Location {
	t.Helper()
	loc, err := time.LoadLocation(name)
	if err != nil {
		t.Fatalf("tzdata unavailable for %s: %v", name, err)
	}
	return loc
}

func utc(s string) time.Time {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		panic(err)
	}
	return t
}

// nextN returns the n occurrences after from, in UTC RFC 3339.
func nextN(s Schedule, from time.Time, n int) []string {
	var out []string
	for at := from; len(out) < n; {
		at = s.Next(at)
		out = append(out, at.UTC().Format(time.RFC3339))
	}
	return out
}

func assertNext(t *testing.T, s Schedule, from string, want ...string) {
	t.Helper()
	got := nextN(s, utc(from), len(want))
	if strings.Join(got, " ") != strings.Join(want, " ") {
		t.Fatalf("from %s\n got  %v\n want %v", from, got, want)
	}
}

// Fall-back: a named-hour time that the clock shows twice fires once, at its
// first instant. Spring-forward: a skipped time fires once, at the jump.
func TestCronNamedHourDST(t *testing.T) {
	london := mustZone(t, "Europe/London")
	ny := mustZone(t, "America/New_York")

	t.Run("london fall-back fires once", func(t *testing.T) {
		// 2026-10-25: 02:00 BST -> 01:00 GMT, so 01:30 happens at 00:30Z and 01:30Z.
		assertNext(t, MustCron("30 1 * * *", InLocation(london)), "2026-10-24T12:00:00Z",
			"2026-10-25T00:30:00Z", "2026-10-26T01:30:00Z")
	})
	t.Run("london spring-forward fires at the jump", func(t *testing.T) {
		// 2026-03-29: 01:00 GMT -> 02:00 BST; 01:30 does not exist.
		assertNext(t, MustCron("30 1 * * *", InLocation(london)), "2026-03-28T12:00:00Z",
			"2026-03-29T01:00:00Z", "2026-03-30T00:30:00Z")
	})
	t.Run("new york fall-back fires once", func(t *testing.T) {
		// 2026-11-01: 02:00 EDT -> 01:00 EST.
		assertNext(t, MustCron("30 1 * * *", InLocation(ny)), "2026-10-31T12:00:00Z",
			"2026-11-01T05:30:00Z", "2026-11-02T06:30:00Z")
	})
	t.Run("new york spring-forward fires at the jump", func(t *testing.T) {
		// 2026-03-08: 02:00 EST -> 03:00 EDT (07:00Z).
		assertNext(t, MustCron("30 2 * * *", InLocation(ny)), "2026-03-07T12:00:00Z",
			"2026-03-08T07:00:00Z", "2026-03-09T06:30:00Z")
	})
	t.Run("new york skipped times coalesce", func(t *testing.T) {
		assertNext(t, MustCron("0,15,30,45 2 * * *", InLocation(ny)), "2026-03-07T12:00:00Z",
			"2026-03-08T07:00:00Z", "2026-03-09T06:00:00Z")
	})
	t.Run("a run in the overlap does not repeat at the second instant", func(t *testing.T) {
		s := MustCron("30 1 * * *", InLocation(ny))
		// Asking from inside the second 01:30 (EST) must not return it.
		assertNext(t, s, "2026-11-01T06:30:00Z", "2026-11-02T06:30:00Z")
		assertNext(t, s, "2026-11-01T05:30:00Z", "2026-11-02T06:30:00Z")
	})
}

// Wildcard-hour patterns step through elapsed time instead.
func TestCronWildcardHourDST(t *testing.T) {
	london := mustZone(t, "Europe/London")
	ny := mustZone(t, "America/New_York")

	t.Run("london fall-back repeats the hour", func(t *testing.T) {
		assertNext(t, MustCron("0 * * * *", InLocation(london)), "2026-10-24T23:30:00Z",
			"2026-10-25T00:00:00Z", "2026-10-25T01:00:00Z", "2026-10-25T02:00:00Z")
	})
	t.Run("london spring-forward skips the hour", func(t *testing.T) {
		assertNext(t, MustCron("0 * * * *", InLocation(london)), "2026-03-28T23:30:00Z",
			"2026-03-29T00:00:00Z", "2026-03-29T01:00:00Z", "2026-03-29T02:00:00Z")
	})
	t.Run("new york fall-back repeats 01:30", func(t *testing.T) {
		assertNext(t, MustCron("30 * * * *", InLocation(ny)), "2026-11-01T04:00:00Z",
			"2026-11-01T04:30:00Z", "2026-11-01T05:30:00Z", "2026-11-01T06:30:00Z", "2026-11-01T07:30:00Z")
	})
	t.Run("new york spring-forward has no 02:30", func(t *testing.T) {
		// 01:30 EST = 06:30Z, then 03:30 EDT = 07:30Z.
		assertNext(t, MustCron("30 * * * *", InLocation(ny)), "2026-03-08T06:00:00Z",
			"2026-03-08T06:30:00Z", "2026-03-08T07:30:00Z")
	})
}

// Lord Howe shifts by 30 minutes and Santiago changes at midnight: neither
// may be assumed away by hour arithmetic.
func TestCronUnusualTransitions(t *testing.T) {
	lh := mustZone(t, "Australia/Lord_Howe")
	scl := mustZone(t, "America/Santiago")

	t.Run("lord howe 30-minute gap", func(t *testing.T) {
		// 2026-10-04 02:00 +10:30 -> 02:30 +11:00 (15:30Z on the 3rd).
		assertNext(t, MustCron("15 2 * * *", InLocation(lh)), "2026-10-03T00:00:00Z",
			"2026-10-03T15:30:00Z", "2026-10-04T15:15:00Z")
	})
	t.Run("lord howe 30-minute overlap, named", func(t *testing.T) {
		// 2026-04-05 02:00 +11:00 -> 01:30 +10:30; 01:45 shows twice.
		assertNext(t, MustCron("45 1 * * *", InLocation(lh)), "2026-04-04T00:00:00Z",
			"2026-04-04T14:45:00Z", "2026-04-05T15:15:00Z")
	})
	t.Run("lord howe 30-minute overlap, wildcard", func(t *testing.T) {
		assertNext(t, MustCron("45 * * * *", InLocation(lh)), "2026-04-04T14:00:00Z",
			"2026-04-04T14:45:00Z", "2026-04-04T15:15:00Z", "2026-04-04T16:15:00Z")
	})
	t.Run("santiago skipped midnight", func(t *testing.T) {
		// 2026-09-06 00:00 -04:00 -> 01:00 -03:00 (04:00Z).
		assertNext(t, MustCron("0 0 * * *", InLocation(scl)), "2026-09-05T12:00:00Z",
			"2026-09-06T04:00:00Z", "2026-09-07T03:00:00Z")
	})
	t.Run("santiago repeated hour before midnight", func(t *testing.T) {
		// 2026-04-05 00:00 -03:00 -> 2026-04-04 23:00 -04:00; 23:30 on the 4th shows twice.
		assertNext(t, MustCron("30 23 * * *", InLocation(scl)), "2026-04-04T12:00:00Z",
			"2026-04-05T02:30:00Z", "2026-04-06T03:30:00Z")
	})
}

// The game-panel cases: weekly on Sunday at 06:00 Los Angeles time, and
// monthly. Both stay on 06:00 local across the zone's changes.
func TestCronWeeklyAndMonthlyInZone(t *testing.T) {
	la := mustZone(t, "America/Los_Angeles")

	weekly := MustCron("0 6 * * 0", InLocation(la))
	// 2026-11-01 is both a Sunday and the fall-back day: 06:00 PST = 14:00Z.
	assertNext(t, weekly, "2026-10-20T00:00:00Z",
		"2026-10-25T13:00:00Z", "2026-11-01T14:00:00Z", "2026-11-08T14:00:00Z")
	// 2026-03-08 is both a Sunday and the spring-forward day: 06:00 PDT = 13:00Z.
	assertNext(t, MustCron("CRON_TZ=America/Los_Angeles 0 6 * * SUN"), "2026-03-01T00:00:00Z",
		"2026-03-01T14:00:00Z", "2026-03-08T13:00:00Z", "2026-03-15T13:00:00Z")
	for _, at := range nextN(weekly, utc("2026-01-01T00:00:00Z"), 60) {
		local := utc(at).In(la)
		if local.Weekday() != time.Sunday || local.Hour() != 6 || local.Minute() != 0 {
			t.Fatalf("weekly occurrence %s is %s local, want Sunday 06:00", at, local)
		}
	}

	monthly := MustCron("0 6 1 * *", InLocation(la))
	assertNext(t, monthly, "2026-10-15T00:00:00Z",
		"2026-11-01T14:00:00Z", "2026-12-01T14:00:00Z", "2027-01-01T14:00:00Z")
	assertNext(t, MustCron("@monthly", InLocation(la)), "2026-10-15T00:00:00Z",
		"2026-11-01T07:00:00Z", "2026-12-01T08:00:00Z")
}

func TestCronDayOfMonthOrDayOfWeek(t *testing.T) {
	// The 13th or any Monday; 2026-02-13 is a Friday, Mondays are the 2nd, 9th and 16th.
	assertNext(t, MustCron("0 12 13 * 1", InLocation(time.UTC)), "2026-02-01T00:00:00Z",
		"2026-02-02T12:00:00Z", "2026-02-09T12:00:00Z", "2026-02-13T12:00:00Z", "2026-02-16T12:00:00Z")
	assertNext(t, MustCron("0 12 * * 1", InLocation(time.UTC)), "2026-02-01T00:00:00Z",
		"2026-02-02T12:00:00Z", "2026-02-09T12:00:00Z", "2026-02-16T12:00:00Z")
}

func TestCronParsing(t *testing.T) {
	ny := mustZone(t, "America/New_York")

	if _, err := Cron("CRON_TZ=Europe/London 0 3 * * *", InLocation(ny)); err == nil {
		t.Error("CRON_TZ plus InLocation: want an error")
	}
	if _, err := Cron("CRON_TZ=Not/AZone 0 3 * * *"); err == nil {
		t.Error("unknown zone: want an error")
	}
	if _, err := Cron("CRON_TZ=Europe/London"); err == nil {
		t.Error("zone with no schedule: want an error")
	}
	if _, err := Cron("not a cron"); err == nil {
		t.Error("garbage: want an error")
	}
	if _, err := Cron("0 0 30 2 *"); err == nil {
		t.Error("30 February: want an error")
	}
	if _, err := Cron("@every 0s"); err == nil {
		t.Error("@every 0s: want an error")
	}
	if _, err := Cron("@every soon"); err == nil {
		t.Error("@every soon: want an error")
	}
	// robfig/cron raised anything shorter to one second; a spec string
	// that asks for less is refused rather than silently changed.
	for _, spec := range []string{"@every 1ms", "@every 999ms", "@every 1ns"} {
		if _, err := Cron(spec); err == nil || !strings.Contains(err.Error(), "at least 1s") {
			t.Errorf("Cron(%q) = %v; want an error naming the 1s minimum", spec, err)
		}
	}
	if _, err := Cron("@every 1s"); err != nil {
		t.Errorf("@every 1s: %v", err)
	}
	// A day-of-month range covering the whole field is unrestricted, so
	// "1-31" with a weekday fires on that weekday only (robfig/cron, which
	// treated only "*" as unrestricted, fired every day).
	assertNext(t, MustCron("0 0 1-31 * 1", InLocation(time.UTC)), "2026-06-03T12:00:00Z", "2026-06-08T00:00:00Z")
	for _, spec := range []string{"*/5 * * * *", "30 9 * * 1-5", "@daily", "@yearly", "TZ=UTC @hourly", "@every 1h30m"} {
		if _, err := Cron(spec); err != nil {
			t.Errorf("Cron(%q): %v", spec, err)
		}
	}
	// A CRON_TZ spec is evaluated in that zone even though InLocation is absent.
	assertNext(t, MustCron("CRON_TZ=America/New_York 30 2 * * *"), "2026-03-07T12:00:00Z", "2026-03-08T07:00:00Z")

	defer func() {
		if recover() == nil {
			t.Error("MustCron with an invalid spec did not panic")
		}
	}()
	MustCron("bad")
}

func TestCronDefaultsToLocal(t *testing.T) {
	s := MustCron("0 3 * * *").(*cronSchedule)
	if s.loc != time.Local {
		t.Fatalf("default location = %v, want time.Local", s.loc)
	}
}

func TestEvery(t *testing.T) {
	assertNext(t, Every(90*time.Minute), "2026-02-01T00:00:00Z",
		"2026-02-01T01:30:00Z", "2026-02-01T03:00:00Z")
	// Aligned to the epoch, not to the instant asked about.
	assertNext(t, Every(time.Hour), "2026-02-01T00:17:00Z", "2026-02-01T01:00:00Z")
	// Before 1970 too.
	assertNext(t, Every(time.Hour), "1969-12-31T22:30:00Z", "1969-12-31T23:00:00Z")
	if got := MustCron("@every 90m"); got != Every(90*time.Minute) {
		t.Errorf("@every 90m = %#v, want Every(90m)", got)
	}
	defer func() {
		if recover() == nil {
			t.Error("Every(0) did not panic")
		}
	}()
	Every(0)
}

// robfig/cron's own schedules plug straight in.
func TestRobfigScheduleSatisfiesSchedule(t *testing.T) {
	r, err := cron.ParseStandard("0 * * * *")
	if err != nil {
		t.Fatal(err)
	}
	var s Schedule = r
	if s.Next(utc("2026-02-01T00:30:00Z")).IsZero() {
		t.Fatal("robfig schedule returned no occurrence")
	}
}

// Resolving every minute of 2026 in a few zones must agree with the zone
// database: each result either shows the asked-for wall time, or is the
// first instant after a skipped one.
func TestResolveWallAgreesWithZoneDatabase(t *testing.T) {
	for _, name := range []string{"Europe/London", "America/New_York", "Australia/Lord_Howe", "America/Santiago"} {
		loc := mustZone(t, name)
		for day := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC); day.Year() == 2026; day = day.AddDate(0, 0, 1) {
			for h := 0; h < 24; h++ {
				for _, mi := range []int{0, 15, 30, 45} {
					got := resolveWall(day.Year(), day.Month(), day.Day(), h, mi, loc)
					lt := got.In(loc)
					exact := lt.Year() == day.Year() && lt.Month() == day.Month() && lt.Day() == day.Day() && lt.Hour() == h && lt.Minute() == mi
					if exact {
						// The first instant: one zone period earlier must not show it too.
						if prev := got.Add(-time.Hour); prev.In(loc).Format("2006-01-02 15:04") == lt.Format("2006-01-02 15:04") {
							t.Fatalf("%s %s %02d:%02d: got the later of two instants %v", name, day.Format("2006-01-02"), h, mi, got)
						}
						if prev := got.Add(-30 * time.Minute); prev.In(loc).Format("2006-01-02 15:04") == lt.Format("2006-01-02 15:04") {
							t.Fatalf("%s %s %02d:%02d: got the later of two instants %v", name, day.Format("2006-01-02"), h, mi, got)
						}
						continue
					}
					// Skipped: the instant just before must show an earlier wall time.
					_, off1 := got.Add(-time.Second).In(loc).Zone()
					_, off2 := lt.Zone()
					if off2 <= off1 {
						t.Fatalf("%s %s %02d:%02d resolved to %v, which is not a forward jump", name, day.Format("2006-01-02"), h, mi, lt)
					}
				}
			}
		}
	}
}
