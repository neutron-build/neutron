package scheduler_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/neutron-build/neutron/go/neutronjobs"
	"github.com/neutron-build/neutron/go/neutronjobs/scheduler"
	"github.com/neutron-build/neutron/go/nucleus"
)

// The clock-step tests against neutronjobs's SQL store, which checks claims
// against the database's clock. Run with a live Nucleus or PostgreSQL:
//
//	NEUTRON_TEST_DATABASE_URL=postgres://postgres@127.0.0.1:55432/postgres \
//	    go test ./neutronjobs/scheduler/ -run SQL -v
func sqlStore(t *testing.T) (scheduler.Store, *nucleus.Client) {
	t.Helper()
	url := os.Getenv("NEUTRON_TEST_DATABASE_URL")
	if url == "" {
		t.Skip("NEUTRON_TEST_DATABASE_URL not set; skipping database integration test")
	}
	ctx := context.Background()
	client, err := nucleus.Connect(ctx, url)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(client.Close)
	if err := neutronjobs.NewQueue(client).EnsureSchema(ctx); err != nil {
		t.Fatalf("ensure schema: %v", err)
	}
	return neutronjobs.NewSQLScheduleStore(client), client
}

func uniqueID(t *testing.T) string {
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	return t.Name() + "-" + hex.EncodeToString(b)
}

func startSQLScheduler(t *testing.T, c *scheduler.FakeClock, st scheduler.Store, id string, sched scheduler.Schedule, rec *scheduler.Recorder) {
	t.Helper()
	s := scheduler.New(scheduler.WithClock(c), scheduler.WithStore(st), scheduler.WithLogger(slog.New(slog.DiscardHandler)))
	t.Cleanup(func() { _ = s.Stop(context.Background()) })
	if err := s.Add(id, sched, rec.Fn); err != nil {
		t.Fatal(err)
	}
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	c.Settle(t)
}

// The forward-then-back step against the SQL store: while the clock is a day
// ahead its claim is refused by the database's clock, so nothing is claimed
// in the future, and once the clock is corrected the schedule carries on.
func TestSQLStoreForwardStepThenCorrection(t *testing.T) {
	st, _ := sqlStore(t)
	id := uniqueID(t)
	const period = 10 * time.Second
	first := time.Now().Truncate(period).Add(period) // the next real occurrence
	c := scheduler.NewFakeClockAt(first.Add(-time.Second))
	rec := scheduler.NewRecorder()
	startSQLScheduler(t, c, st, id, scheduler.Every(period), rec)

	c.Advance(time.Second)
	rec.ExpectAt(t, first)
	c.Settle(t)

	c.Suspend(24 * time.Hour) // a day ahead of the database
	c.Resume()
	c.Settle(t)
	rec.ExpectNone(t) // refused: ErrClockAhead
	if last, err := st.Last(context.Background(), id); err != nil || !last.Equal(first) {
		t.Fatalf("last = %v, %v; want %v (nothing claimed in the future)", last, err, first)
	}

	c.Suspend(-24 * time.Hour) // corrected
	c.Resume()
	c.Settle(t)
	for i := 1; i <= 2; i++ {
		c.Advance(period)
		rec.ExpectAt(t, first.Add(time.Duration(i)*period))
		c.Settle(t)
	}
}

// A future claim already in the table (from a replica of an earlier version,
// or a database whose clock was wrong) does not stall the schedule: it
// carries on under the second key and the future occurrence is untouched.
func TestSQLStoreCarriesOnPastAFutureClaim(t *testing.T) {
	st, client := sqlStore(t)
	id := uniqueID(t)
	ctx := context.Background()
	future := time.Now().UTC().Add(24 * time.Hour).Truncate(time.Second)
	if _, err := client.Pool().Exec(ctx,
		`INSERT INTO _neutron_schedules (id, last_occurrence) VALUES ($1, $2)`, id, future); err != nil {
		t.Fatalf("seed future claim: %v", err)
	}

	const period = 10 * time.Second
	first := time.Now().Truncate(period).Add(period)
	c := scheduler.NewFakeClockAt(first.Add(-time.Second))
	rec := scheduler.NewRecorder()
	startSQLScheduler(t, c, st, id, scheduler.Every(period), rec)
	rec.ExpectNone(t) // no back-fill

	for i := 0; i < 2; i++ {
		if i == 0 {
			c.Advance(time.Second)
		} else {
			c.Advance(period)
		}
		rec.ExpectAt(t, first.Add(time.Duration(i)*period))
		c.Settle(t)
	}
	if last, err := st.Last(ctx, id); err != nil || !last.Equal(future) {
		t.Fatalf("own key = %v, %v; want the future claim %v left in place", last, err, future)
	}
	if last, err := st.Last(ctx, id+scheduler.ClockStepSuffix); err != nil || !last.Equal(first.Add(period)) {
		t.Fatalf("second key = %v, %v; want %v", last, err, first.Add(period))
	}
}
