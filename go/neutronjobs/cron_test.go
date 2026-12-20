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

func TestNextFireAlignsIntervalsAcrossProcesses(t *testing.T) {
	schedule, err := cron.ParseStandard("@every 5m")
	if err != nil {
		t.Fatal(err)
	}
	want := time.Date(2026, 1, 5, 9, 5, 0, 0, time.UTC)
	for _, boot := range []time.Time{
		time.Date(2026, 1, 5, 9, 0, 0, 0, time.UTC),
		time.Date(2026, 1, 5, 9, 1, 13, 7, time.UTC),
		time.Date(2026, 1, 5, 9, 4, 59, 0, time.UTC),
	} {
		if got := nextFire(schedule, boot); !got.Equal(want) {
			t.Errorf("nextFire from %s = %s, want %s", boot, got, want)
		}
	}
	if got := nextFire(schedule, want); !got.Equal(want.Add(5 * time.Minute)) {
		t.Errorf("a tick must move on to the next slot, got %s", got)
	}
}

func TestTickIDSeparatesSchedules(t *testing.T) {
	slot := time.Date(2026, 1, 5, 9, 5, 0, 0, time.UTC)
	base := tickID("@hourly", "sync", []byte(`"a"`), slot)
	if got := tickID("@hourly", "sync", []byte(`"a"`), slot.In(time.FixedZone("x", 3600))); got != base {
		t.Error("the same instant in another zone must give the same id")
	}
	for name, other := range map[string]string{
		"spec":    tickID("@daily", "sync", []byte(`"a"`), slot),
		"type":    tickID("@hourly", "sync2", []byte(`"a"`), slot),
		"payload": tickID("@hourly", "sync", []byte(`"b"`), slot),
		"slot":    tickID("@hourly", "sync", []byte(`"a"`), slot.Add(time.Hour)),
	} {
		if other == base {
			t.Errorf("a different %s must give a different id", name)
		}
	}
}
