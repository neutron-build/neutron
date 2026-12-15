package neutronjobs

import (
	"context"
	"log/slog"
	"testing"
	"time"

	cron "github.com/robfig/cron/v3"
)

// Schedule accepts standard cron specs (including real field semantics that the
// old interval-only parser could not express) and rejects invalid ones.
func TestScheduleAcceptsStandardCron(t *testing.T) {
	q := &Queue{logger: slog.Default()}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel() // cancels immediately so the scheduler goroutine exits before firing

	valid := []string{
		"*/5 * * * *", // every 5 minutes
		"30 9 * * 1",  // 09:30 every Monday — impossible with the old parser
		"0 0 1 * *",   // midnight on the 1st of each month
		"@every 1h",
		"@daily",
	}
	for _, spec := range valid {
		if err := q.Schedule(ctx, spec, "job", nil); err != nil {
			t.Errorf("Schedule(%q) returned error: %v", spec, err)
		}
	}

	if err := q.Schedule(ctx, "not a cron", "job", nil); err == nil {
		t.Error("expected an error for an invalid cron expression")
	}
}

// The standard 5-field semantics fire at the correct wall-clock time, not on a
// fixed interval — the core defect the old parser had.
func TestCronStandardFieldSemantics(t *testing.T) {
	schedule, err := cron.ParseStandard("30 9 * * 1") // 09:30 on Mondays
	if err != nil {
		t.Fatalf("ParseStandard: %v", err)
	}
	// From a Wednesday, the next activation must be the following Monday at 09:30.
	from := time.Date(2026, time.June, 3, 12, 0, 0, 0, time.UTC) // Wed
	next := schedule.Next(from)
	if next.Weekday() != time.Monday {
		t.Errorf("next.Weekday() = %v, want Monday", next.Weekday())
	}
	if next.Hour() != 9 || next.Minute() != 30 {
		t.Errorf("next time = %02d:%02d, want 09:30", next.Hour(), next.Minute())
	}
}

// A CRON_TZ prefix evaluates the schedule in that IANA zone, following its
// wall clock across a DST change, and Schedule rejects an unknown zone.
func TestCronTimeZonePrefix(t *testing.T) {
	london, err := time.LoadLocation("Europe/London")
	if err != nil {
		t.Skipf("tzdata unavailable: %v", err)
	}
	schedule, err := cron.ParseStandard("CRON_TZ=Europe/London 0 3 * * 0") // 03:00 London, Sundays
	if err != nil {
		t.Fatalf("ParseStandard: %v", err)
	}
	// Saturday 2026-03-28 is the last Sunday-eve on GMT; Sunday 2026-03-29 is
	// the BST change (01:00 GMT -> 02:00 BST), so 03:00 London is 02:00 UTC.
	from := time.Date(2026, time.March, 28, 12, 0, 0, 0, time.UTC)
	next := schedule.Next(from)
	if want := time.Date(2026, time.March, 29, 3, 0, 0, 0, london); !next.Equal(want) {
		t.Fatalf("next = %v, want %v", next, want)
	}
	if next.UTC().Hour() != 2 {
		t.Fatalf("next in UTC = %v, want 02:00 (BST)", next.UTC())
	}
	following := schedule.Next(next)
	if want := time.Date(2026, time.April, 5, 3, 0, 0, 0, london); !following.Equal(want) {
		t.Fatalf("following = %v, want %v", following, want)
	}

	q := &Queue{logger: slog.Default()}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := q.Schedule(ctx, "CRON_TZ=America/New_York 30 9 * * 1-5", "job", nil); err != nil {
		t.Errorf("Schedule with CRON_TZ: %v", err)
	}
	if err := q.Schedule(ctx, "CRON_TZ=Not/AZone 0 3 * * *", "job", nil); err == nil {
		t.Error("expected an error for an unknown time zone")
	}
}
