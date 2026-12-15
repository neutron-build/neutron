package neutronjobs

import (
	"context"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/neutron-build/neutron/go/neutronjobs/scheduler"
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
	// robfig/cron ran "@every 1ms" once a second; it is refused now.
	if err := q.Schedule(ctx, "@every 1ms", "job", nil); err == nil || !strings.Contains(err.Error(), "at least 1s") {
		t.Errorf("Schedule(@every 1ms) = %v; want an error naming the 1s minimum", err)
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

// A CRON_TZ prefix evaluates the schedule in that IANA zone, and Schedule
// rejects an unknown zone.
func TestCronTimeZonePrefix(t *testing.T) {
	london, err := time.LoadLocation("Europe/London")
	if err != nil {
		t.Skipf("tzdata unavailable: %v", err)
	}
	schedule, err := scheduler.Cron("CRON_TZ=Europe/London 0 3 * * 0") // 03:00 London, Sundays
	if err != nil {
		t.Fatalf("Cron: %v", err)
	}
	// Sunday 2026-03-29 is the BST change (01:00 GMT -> 02:00 BST), so 03:00
	// London is 02:00 UTC.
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

// Schedule follows Vixie DST rules. robfig/cron's own evaluation, which it
// used before, fired a named-hour job twice in a fall-back overlap and skipped
// it on a spring-forward day.
func TestScheduleUsesVixieDSTRules(t *testing.T) {
	london, err := time.LoadLocation("Europe/London")
	if err != nil {
		t.Skipf("tzdata unavailable: %v", err)
	}
	const spec = "CRON_TZ=Europe/London 30 1 * * *"
	s, err := scheduler.Cron(spec)
	if err != nil {
		t.Fatal(err)
	}
	// Fall-back, 2026-10-25: 01:30 London happens at 00:30Z and 01:30Z.
	first := s.Next(time.Date(2026, 10, 24, 12, 0, 0, 0, time.UTC))
	if want := time.Date(2026, 10, 25, 0, 30, 0, 0, time.UTC); !first.Equal(want) {
		t.Fatalf("fall-back: first = %v, want %v", first.UTC(), want)
	}
	if second := s.Next(first); second.In(london).Day() != 26 {
		t.Fatalf("fall-back: ran twice on the 25th (second at %v)", second.UTC())
	}
	// Spring-forward, 2026-03-29: 01:30 London does not exist; run at the jump.
	if got, want := s.Next(time.Date(2026, 3, 28, 12, 0, 0, 0, time.UTC)), time.Date(2026, 3, 29, 1, 0, 0, 0, time.UTC); !got.Equal(want) {
		t.Fatalf("spring-forward: got %v, want %v", got.UTC(), want)
	}
}

// The default id is jobType + spec, so scheduling the same job twice needs an
// explicit id; the id is released when the schedule's context ends.
func TestScheduleIDs(t *testing.T) {
	q := &Queue{logger: slog.Default()}
	ctx, cancel := context.WithCancel(context.Background())
	if err := q.Schedule(ctx, "@hourly", "report", nil); err != nil {
		t.Fatal(err)
	}
	if err := q.Schedule(ctx, "@hourly", "report", nil); err == nil {
		t.Fatal("same job type and spec twice: want an error")
	}
	if err := q.Schedule(ctx, "@hourly", "report", nil, WithScheduleID("report-2")); err != nil {
		t.Fatalf("explicit id: %v", err)
	}
	if got := ids(q); strings.Join(got, ",") != "report @hourly,report-2" {
		t.Fatalf("entries = %v", got)
	}
	cancel()
	waitFor(t, func() bool { return len(ids(q)) == 0 })

	// The scheduler stopped with its last schedule; a new one starts afresh.
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	if err := q.Schedule(ctx2, "@hourly", "report", nil); err != nil {
		t.Fatalf("reschedule after cancel: %v", err)
	}
}

func TestScheduleRejectsUnmarshalablePayload(t *testing.T) {
	q := &Queue{logger: slog.Default()}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := q.Schedule(ctx, "@hourly", "job", make(chan int)); err == nil {
		t.Fatal("a payload that cannot be marshalled must be refused up front")
	}
}

// Each schedule's store is used for that schedule only.
func TestScheduleStoreIsPerSchedule(t *testing.T) {
	q := &Queue{logger: slog.Default()}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a, b := &countingStore{Store: scheduler.NewMemoryStore()}, &countingStore{Store: scheduler.NewMemoryStore()}
	if err := q.Schedule(ctx, "@hourly", "a", nil, WithScheduleStore(a)); err != nil {
		t.Fatal(err)
	}
	if err := q.Schedule(ctx, "@hourly", "b", nil, WithScheduleStore(b)); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return a.lasts.Load() > 0 && b.lasts.Load() > 0 })
	if a.ids() != "a @hourly" || b.ids() != "b @hourly" {
		t.Fatalf("store a saw %q, store b saw %q", a.ids(), b.ids())
	}
}

type countingStore struct {
	scheduler.Store
	lasts atomic.Int32
	mu    sync.Mutex
	seen  map[string]bool
}

func (c *countingStore) Last(ctx context.Context, id string) (time.Time, error) {
	c.mu.Lock()
	if c.seen == nil {
		c.seen = map[string]bool{}
	}
	c.seen[id] = true
	c.mu.Unlock()
	c.lasts.Add(1)
	return c.Store.Last(ctx, id)
}

func (c *countingStore) ids() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []string
	for id := range c.seen {
		out = append(out, id)
	}
	sort.Strings(out)
	return strings.Join(out, ",")
}

func ids(q *Queue) []string {
	q.schedules.mu.Lock()
	s := q.schedules.s
	q.schedules.mu.Unlock()
	if s == nil {
		return nil
	}
	var out []string
	for _, e := range s.Entries() {
		out = append(out, e.ID)
	}
	return out
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met within 5s")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// Cancelling a schedule and adding the same id straight away works: the
// cancelled schedule is removed before the new one is added, not whenever
// its cleanup goroutine gets to run.
func TestScheduleReAddRightAfterCancel(t *testing.T) {
	q := &Queue{logger: slog.Default()}
	keep, stop := context.WithCancel(context.Background())
	defer stop()
	// Another schedule keeps the shared scheduler running throughout.
	if err := q.Schedule(keep, "@daily", "other", nil); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 50; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		if err := q.Schedule(ctx, "@hourly", "report", nil); err != nil {
			t.Fatalf("round %d: %v", i, err)
		}
		cancel()
	}
	stop()
	waitFor(t, func() bool { return len(ids(q)) == 0 })
}

// The default store forgets a schedule when it is removed: adding the id
// again later starts with no history, so the occurrences in between are not
// caught up as if the process had been down.
func TestScheduleRemovalClearsDefaultStoreHistory(t *testing.T) {
	q := &Queue{logger: slog.Default()}
	keep, stop := context.WithCancel(context.Background())
	defer stop()
	if err := q.Schedule(keep, "@daily", "other", nil); err != nil {
		t.Fatal(err)
	}
	const id = "report @hourly"
	ctx, cancel := context.WithCancel(context.Background())
	if err := q.Schedule(ctx, "@hourly", "report", nil); err != nil {
		t.Fatal(err)
	}
	q.schedules.mu.Lock()
	st, err := q.schedules.routes.get(id)
	q.schedules.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	claimed := time.Now().Add(-3 * time.Hour).Truncate(time.Hour)
	if ok, err := st.Claim(context.Background(), id, claimed); !ok || err != nil {
		t.Fatalf("claim = %v, %v", ok, err)
	}
	cancel()
	waitFor(t, func() bool { return strings.Join(ids(q), ",") == "other @daily" })

	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	if err := q.Schedule(ctx2, "@hourly", "report", nil); err != nil {
		t.Fatal(err)
	}
	q.schedules.mu.Lock()
	st, err = q.schedules.routes.get(id)
	q.schedules.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if last, err := st.Last(context.Background(), id); err != nil || !last.IsZero() {
		t.Fatalf("history after removal and re-add = %v, %v; want none", last, err)
	}
}
