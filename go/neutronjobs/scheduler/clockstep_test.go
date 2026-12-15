package scheduler

import (
	"context"
	"log/slog"
	"path/filepath"
	"testing"
	"time"
)

// clockStepStores are the stores with no clock of their own, where a claim
// made while the process's clock was ahead lands in the store.
func clockStepStores(t *testing.T) map[string]func() Store {
	path := filepath.Join(t.TempDir(), "schedules.json")
	return map[string]func() Store{
		"memory": func() Store { return NewMemoryStore() },
		"file": func() Store {
			st, err := NewFileStore(path)
			if err != nil {
				t.Fatal(err)
			}
			return st
		},
	}
}

// The wall clock jumps a day ahead, the scheduler claims and runs the
// occurrence it then thinks is due, and the clock is corrected. The schedule
// must carry on at its real occurrences instead of waiting a day for the
// next one after the durable future claim; and the future claim keeps its
// at-most-once guarantee: when real time reaches it, it does not run again.
func TestSchedulerForwardStepThenCorrection(t *testing.T) {
	for name, newStore := range clockStepStores(t) {
		t.Run(name, func(t *testing.T) {
			c := newFakeClock("2026-02-01T00:59:00Z")
			rec := newRecorder()
			s := startScheduler(t, c, WithStore(newStore()))
			mustAdd(t, s, "hourly", MustCron("0 * * * *", InLocation(time.UTC)), rec.fn)
			c.settle(t)
			c.Advance(time.Minute)
			rec.expect(t, "2026-02-01T01:00:00Z")
			c.settle(t)

			c.Suspend(24 * time.Hour) // the clock wrongly jumps a day ahead
			c.Resume()
			rec.expect(t, "2026-02-02T01:00:00Z") // claimed in the future
			c.settle(t)
			c.Suspend(-24 * time.Hour) // NTP corrects it: 2026-02-01T01:00
			c.Resume()
			c.settle(t)

			for h := 2; h <= 24; h++ {
				c.Advance(time.Hour)
				rec.expect(t, utc("2026-02-01T00:00:00Z").Add(time.Duration(h)*time.Hour).Format(time.RFC3339))
				c.settle(t)
			}
			c.Advance(time.Hour) // 2026-02-02T01:00, claimed while the clock was ahead
			c.settle(t)
			rec.expectNone(t)
			c.Advance(time.Hour)
			rec.expect(t, "2026-02-02T02:00:00Z")
		})
	}
}

// A claim already in the store that lies beyond the clock (written by a
// process whose clock was ahead) does not stall an entry loaded later: it
// carries on from now without back-filling, and the future occurrence still
// runs at most once. This also covers a restart in the middle of the
// recovery.
func TestSchedulerLoadsPastAFutureClaim(t *testing.T) {
	for name, newStore := range clockStepStores(t) {
		t.Run(name, func(t *testing.T) {
			st := newStore()
			if ok, err := st.Claim(context.Background(), "hourly", utc("2026-02-01T05:00:00Z")); !ok || err != nil {
				t.Fatalf("seed claim = %v, %v", ok, err)
			}
			c := newFakeClock("2026-02-01T00:30:00Z")
			sched := MustCron("0 * * * *", InLocation(time.UTC))
			start := func(st Store) (*Scheduler, *recorder) {
				rec := newRecorder()
				s := New(withClock(c), WithStore(st), WithLogger(quietLogger()))
				mustAdd(t, s, "hourly", sched, rec.fn)
				if err := s.Start(context.Background()); err != nil {
					t.Fatal(err)
				}
				c.settle(t)
				return s, rec
			}
			s, rec := start(st)
			rec.expectNone(t) // no back-fill
			c.Advance(30 * time.Minute)
			rec.expect(t, "2026-02-01T01:00:00Z")
			c.settle(t)
			c.Advance(time.Hour)
			rec.expect(t, "2026-02-01T02:00:00Z")
			c.settle(t)
			if err := s.Stop(context.Background()); err != nil {
				t.Fatal(err)
			}

			// Restart (reopening a file store from disk): 02:00 is claimed
			// and does not run again.
			if name == "file" {
				st = newStore()
			}
			c.Suspend(10 * time.Minute)
			s, rec = start(st)
			defer s.Stop(context.Background())
			rec.expectNone(t)
			c.Advance(50 * time.Minute)
			rec.expect(t, "2026-02-01T03:00:00Z")
			c.settle(t)
			c.Advance(time.Hour)
			rec.expect(t, "2026-02-01T04:00:00Z")
			c.settle(t)
			c.Advance(time.Hour) // 05:00 was claimed before the scheduler started
			c.settle(t)
			rec.expectNone(t)
			c.Advance(time.Hour)
			rec.expect(t, "2026-02-01T06:00:00Z")
		})
	}
}

func quietLogger() *slog.Logger { return slog.New(slog.DiscardHandler) }
