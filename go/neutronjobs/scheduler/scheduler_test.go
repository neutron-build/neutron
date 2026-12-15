package scheduler

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeClock lets a test move the wall clock. Advance fires timers that come
// due, like ordinary time passing. Suspend moves the wall clock without
// firing anything, like a host asleep: Go timers run on the monotonic clock,
// which does not advance while suspended. Resume then fires the pending
// timers, as the capped wait does a little after the host wakes.
type fakeClock struct {
	mu     sync.Mutex
	now    time.Time
	timers []*fakeTimer
	armed  chan time.Duration
}

type fakeTimer struct {
	at time.Time
	ch chan time.Time
}

func newFakeClock(start string) *fakeClock {
	return &fakeClock{now: utc(start), armed: make(chan time.Duration, 1024)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) After(d time.Duration) (<-chan time.Time, func() bool) {
	c.mu.Lock()
	ft := &fakeTimer{at: c.now.Add(d), ch: make(chan time.Time, 1)}
	c.timers = append(c.timers, ft)
	c.mu.Unlock()
	c.armed <- d
	return ft.ch, func() bool { return c.remove(ft) }
}

func (c *fakeClock) remove(ft *fakeTimer) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i, x := range c.timers {
		if x == ft {
			c.timers = append(c.timers[:i], c.timers[i+1:]...)
			return true
		}
	}
	return false
}

func (c *fakeClock) fire(all bool) {
	c.mu.Lock()
	var keep []*fakeTimer
	for _, ft := range c.timers {
		if all || !ft.at.After(c.now) {
			ft.ch <- c.now
		} else {
			keep = append(keep, ft)
		}
	}
	c.timers = keep
	c.mu.Unlock()
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
	c.fire(false)
}

func (c *fakeClock) Suspend(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func (c *fakeClock) Resume() { c.fire(true) }

// settle waits until the scheduler has re-armed its timer and then stays
// quiet, so every tick a step caused has finished. It returns the longest
// wait requested meanwhile.
func (c *fakeClock) settle(t *testing.T) time.Duration {
	t.Helper()
	var longest time.Duration
	select {
	case d := <-c.armed:
		longest = d
	case <-time.After(5 * time.Second):
		t.Fatal("scheduler never re-armed its timer")
	}
	for {
		select {
		case d := <-c.armed:
			longest = max(longest, d)
		case <-time.After(50 * time.Millisecond):
			return longest
		}
	}
}

// recorder collects the occurrences a Func was called with.
type recorder struct {
	mu   sync.Mutex
	runs []time.Time
	ch   chan time.Time
}

func newRecorder() *recorder { return &recorder{ch: make(chan time.Time, 1024)} }

func (r *recorder) fn(_ context.Context, at time.Time) error {
	r.mu.Lock()
	r.runs = append(r.runs, at)
	r.mu.Unlock()
	r.ch <- at
	return nil
}

func (r *recorder) expect(t *testing.T, want string) {
	t.Helper()
	select {
	case got := <-r.ch:
		if !got.Equal(utc(want)) {
			t.Fatalf("ran occurrence %s, want %s", got.UTC().Format(time.RFC3339), want)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("occurrence %s never ran", want)
	}
}

func (r *recorder) expectNone(t *testing.T) {
	t.Helper()
	select {
	case got := <-r.ch:
		t.Fatalf("unexpected run of occurrence %s", got.UTC().Format(time.RFC3339))
	case <-time.After(100 * time.Millisecond):
	}
}

func startScheduler(t *testing.T, c *fakeClock, opts ...Option) *Scheduler {
	t.Helper()
	quiet := WithLogger(slog.New(slog.DiscardHandler))
	s := New(append([]Option{withClock(c), quiet}, opts...)...)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := s.Stop(ctx); err != nil {
			t.Errorf("stop: %v", err)
		}
	})
	if err := s.Start(context.Background()); err != nil {
		t.Fatalf("start: %v", err)
	}
	return s
}

func mustAdd(t *testing.T, s *Scheduler, id string, sched Schedule, fn Func, opts ...EntryOption) {
	t.Helper()
	if err := s.Add(id, sched, fn, opts...); err != nil {
		t.Fatalf("add %s: %v", id, err)
	}
}

func TestSchedulerRunsOnTimeWithCappedWaits(t *testing.T) {
	c := newFakeClock("2026-02-01T00:30:00Z")
	rec := newRecorder()
	s := startScheduler(t, c)
	mustAdd(t, s, "hourly", Every(time.Hour), rec.fn)
	if d := c.settle(t); d > defaultMaxWait {
		t.Fatalf("waited %v, more than MaxWait", d)
	}
	rec.expectNone(t)

	c.Advance(30 * time.Minute)
	rec.expect(t, "2026-02-01T01:00:00Z")
	if d := c.settle(t); d > defaultMaxWait {
		t.Fatalf("waited %v, more than MaxWait", d)
	}
	e := s.Entries()
	if len(e) != 1 || e[0].ID != "hourly" || !e[0].LastClaimed.Equal(utc("2026-02-01T01:00:00Z")) || !e[0].Next.Equal(utc("2026-02-01T02:00:00Z")) {
		t.Fatalf("entries = %+v", e)
	}
}

func TestSchedulerMaxWaitOption(t *testing.T) {
	c := newFakeClock("2026-02-01T00:30:00Z")
	s := startScheduler(t, c, WithMaxWait(time.Second))
	mustAdd(t, s, "weekly", MustCron("0 6 * * 0", InLocation(time.UTC)), newRecorder().fn)
	if d := c.settle(t); d > time.Second {
		t.Fatalf("waited %v, more than WithMaxWait(1s)", d)
	}
}

// A host that sleeps for five hours must not strand the timer, and on waking
// runs the latest missed occurrence once, not five times.
func TestSchedulerSuspendCatchesUpOnce(t *testing.T) {
	c := newFakeClock("2026-02-01T00:59:00Z")
	rec := newRecorder()
	s := startScheduler(t, c)
	mustAdd(t, s, "hourly", MustCron("0 * * * *", InLocation(time.UTC)), rec.fn)
	c.settle(t)
	c.Advance(time.Minute)
	rec.expect(t, "2026-02-01T01:00:00Z")
	c.settle(t)

	c.Suspend(5*time.Hour + 10*time.Minute) // now 06:10, nothing fired
	rec.expectNone(t)
	c.Resume() // the capped wait expires shortly after wake-up
	rec.expect(t, "2026-02-01T06:00:00Z")
	c.settle(t)
	rec.expectNone(t)

	c.Advance(50 * time.Minute)
	rec.expect(t, "2026-02-01T07:00:00Z")
}

// A wall clock stepped backwards must not repeat a claimed occurrence.
func TestSchedulerClockStepBackDoesNotRepeat(t *testing.T) {
	c := newFakeClock("2026-02-01T00:59:00Z")
	rec := newRecorder()
	s := startScheduler(t, c)
	mustAdd(t, s, "hourly", Every(time.Hour), rec.fn)
	c.settle(t)
	c.Advance(time.Minute)
	rec.expect(t, "2026-02-01T01:00:00Z")
	c.settle(t)

	c.Suspend(-40 * time.Minute) // NTP steps the clock back to 00:20
	c.Resume()
	c.settle(t)
	c.Advance(40 * time.Minute) // 01:00 again
	c.settle(t)
	rec.expectNone(t)
	c.Advance(time.Hour)
	rec.expect(t, "2026-02-01T02:00:00Z")
}

func TestSchedulerCatchUpNone(t *testing.T) {
	c := newFakeClock("2026-02-01T00:59:00Z")
	rec := newRecorder()
	st := NewMemoryStore()
	s := startScheduler(t, c, WithStore(st))
	mustAdd(t, s, "hourly", Every(time.Hour), rec.fn, WithCatchUp(CatchUpNone))
	c.settle(t)
	c.Advance(time.Minute)
	rec.expect(t, "2026-02-01T01:00:00Z") // on time still runs

	c.settle(t)
	c.Suspend(5*time.Hour + 10*time.Minute)
	c.Resume()
	c.settle(t)
	rec.expectNone(t)
	if last, _ := st.Last(context.Background(), "hourly"); !last.Equal(utc("2026-02-01T06:00:00Z")) {
		t.Fatalf("missed occurrence not claimed: last = %v", last)
	}
	c.Advance(50 * time.Minute)
	rec.expect(t, "2026-02-01T07:00:00Z")
}

func TestSchedulerMaxLateness(t *testing.T) {
	for _, tc := range []struct {
		lateness time.Duration
		runs     bool
	}{{5 * time.Minute, false}, {time.Hour, true}} {
		c := newFakeClock("2026-02-01T00:59:00Z")
		rec := newRecorder()
		st := NewMemoryStore()
		s := startScheduler(t, c, WithStore(st))
		mustAdd(t, s, "hourly", Every(time.Hour), rec.fn, WithMaxLateness(tc.lateness))
		c.settle(t)
		c.Advance(time.Minute)
		rec.expect(t, "2026-02-01T01:00:00Z")
		c.settle(t)
		c.Suspend(5*time.Hour + 10*time.Minute)
		c.Resume()
		if tc.runs {
			rec.expect(t, "2026-02-01T06:00:00Z")
		} else {
			c.settle(t)
			rec.expectNone(t)
		}
		if last, _ := st.Last(context.Background(), "hourly"); !last.Equal(utc("2026-02-01T06:00:00Z")) {
			t.Fatalf("lateness %v: last = %v, want the missed occurrence claimed", tc.lateness, last)
		}
	}
}

func TestSchedulerOverlap(t *testing.T) {
	for _, allow := range []bool{false, true} {
		c := newFakeClock("2026-02-01T00:59:00Z")
		started := make(chan time.Time, 10)
		release := make(chan struct{})
		fn := func(ctx context.Context, at time.Time) error {
			started <- at
			<-release
			return nil
		}
		s := startScheduler(t, c)
		var opts []EntryOption
		if allow {
			opts = append(opts, AllowOverlap())
		}
		mustAdd(t, s, "slow", Every(time.Hour), fn, opts...)
		c.settle(t)
		c.Advance(time.Minute)
		<-started
		c.settle(t)
		if e := s.Entries(); !e[0].Running {
			t.Fatalf("entry not reported running: %+v", e)
		}
		c.Advance(time.Hour)
		c.settle(t)
		select {
		case at := <-started:
			if !allow {
				t.Fatalf("overlapping run of %v started without AllowOverlap", at)
			}
		case <-time.After(100 * time.Millisecond):
			if allow {
				t.Fatal("AllowOverlap: second run did not start")
			}
		}
		close(release)
	}
}

// Restarting from a FileStore neither repeats a claimed occurrence nor loses
// one, and downtime produces a single catch-up.
func TestSchedulerRestartWithFileStore(t *testing.T) {
	path := filepath.Join(t.TempDir(), "schedules.json")
	sched := MustCron("0 * * * *", InLocation(time.UTC))
	c := newFakeClock("2026-02-01T00:59:00Z")

	run := func(steps func(c *fakeClock, rec *recorder)) {
		st, err := NewFileStore(path)
		if err != nil {
			t.Fatal(err)
		}
		rec := newRecorder()
		s := New(withClock(c), WithStore(st))
		mustAdd(t, s, "backup", sched, rec.fn)
		if err := s.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		c.settle(t)
		steps(c, rec)
		if err := s.Stop(context.Background()); err != nil {
			t.Fatal(err)
		}
	}

	run(func(c *fakeClock, rec *recorder) {
		c.Advance(time.Minute)
		rec.expect(t, "2026-02-01T01:00:00Z")
		c.settle(t)
	})
	// Restart thirty seconds later: 01:00 is claimed and must not run again.
	c.Suspend(30 * time.Second)
	run(func(c *fakeClock, rec *recorder) {
		rec.expectNone(t)
		c.Advance(59*time.Minute + 30*time.Second)
		rec.expect(t, "2026-02-01T02:00:00Z")
		c.settle(t)
	})
	// Down for three hours: one catch-up, for the latest missed occurrence.
	c.Suspend(3*time.Hour + 10*time.Minute)
	run(func(c *fakeClock, rec *recorder) {
		rec.expect(t, "2026-02-01T05:00:00Z")
		rec.expectNone(t)
	})
}

func TestSchedulerNoHistoryNeverBackfills(t *testing.T) {
	c := newFakeClock("2026-02-01T05:10:00Z")
	rec := newRecorder()
	s := startScheduler(t, c)
	mustAdd(t, s, "hourly", Every(time.Hour), rec.fn)
	c.settle(t)
	rec.expectNone(t)
	if e := s.Entries(); !e[0].Next.Equal(utc("2026-02-01T06:00:00Z")) || !e[0].LastClaimed.IsZero() {
		t.Fatalf("entries = %+v", e)
	}
}

// Two schedulers sharing one store run each of 50 occurrences exactly once.
func TestSchedulerSharedStoreRunsOncePerOccurrence(t *testing.T) {
	c := newFakeClock("2026-02-01T00:00:00Z")
	st := NewMemoryStore()
	var mu sync.Mutex
	runs := map[time.Time]int{}
	fn := func(_ context.Context, at time.Time) error {
		mu.Lock()
		runs[at]++
		mu.Unlock()
		return nil
	}
	a := startScheduler(t, c, WithStore(st))
	b := startScheduler(t, c, WithStore(st))
	mustAdd(t, a, "job", Every(time.Hour), fn)
	mustAdd(t, b, "job", Every(time.Hour), fn)
	c.settle(t)
	for i := 0; i < 50; i++ {
		c.Advance(time.Hour)
		c.settle(t)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		mu.Lock()
		n := len(runs)
		mu.Unlock()
		if n == 50 || time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(runs) != 50 {
		t.Fatalf("ran %d distinct occurrences, want 50", len(runs))
	}
	for at, n := range runs {
		if n != 1 {
			t.Fatalf("occurrence %v ran %d times", at, n)
		}
	}
}

// The same with the real clock and real timers, many times over.
func TestSchedulerSharedStoreRealClock(t *testing.T) {
	st := NewMemoryStore()
	var mu sync.Mutex
	runs := map[time.Time]int{}
	fn := func(_ context.Context, at time.Time) error {
		mu.Lock()
		runs[at]++
		mu.Unlock()
		return nil
	}
	var all []*Scheduler
	for i := 0; i < 4; i++ {
		s := New(WithStore(st), WithMaxWait(5*time.Millisecond))
		mustAdd(t, s, "job", Every(10*time.Millisecond), fn)
		if err := s.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		all = append(all, s)
	}
	time.Sleep(300 * time.Millisecond)
	for _, s := range all {
		if err := s.Stop(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if len(runs) < 5 {
		t.Fatalf("only %d occurrences ran in 300ms of a 10ms schedule", len(runs))
	}
	for at, n := range runs {
		if n != 1 {
			t.Fatalf("occurrence %v ran %d times", at, n)
		}
	}
}

// A minutely schedule resumed after 30 days down does bounded work.
func TestSchedulerLongDowntimeIsBounded(t *testing.T) {
	now := utc("2026-03-31T12:00:30Z")
	last := now.Add(-30 * 24 * time.Hour).Truncate(time.Minute)
	for name, sched := range map[string]Schedule{
		"cron":  MustCron("* * * * *", InLocation(mustZone(t, "America/New_York"))),
		"every": Every(time.Minute),
	} {
		start := time.Now()
		due := latestDue(sched, sched.Next(last), now)
		if el := time.Since(start); el > 50*time.Millisecond {
			t.Errorf("%s: latestDue took %v", name, el)
		}
		if !due.Equal(utc("2026-03-31T12:00:00Z")) {
			t.Errorf("%s: latestDue = %v", name, due)
		}
	}

	st := NewMemoryStore()
	if _, err := st.Claim(context.Background(), "minutely", last); err != nil {
		t.Fatal(err)
	}
	c := newFakeClock("2026-03-31T12:00:30Z")
	rec := newRecorder()
	s := startScheduler(t, c, WithStore(st))
	start := time.Now()
	mustAdd(t, s, "minutely", MustCron("* * * * *", InLocation(time.UTC)), rec.fn)
	rec.expect(t, "2026-03-31T12:00:00Z")
	if el := time.Since(start); el > 50*time.Millisecond {
		t.Errorf("catch-up after 30 days took %v", el)
	}
}

func TestSchedulerRecoversPanics(t *testing.T) {
	var buf bytes.Buffer
	var mu sync.Mutex
	logger := slog.New(slog.NewTextHandler(lockedWriter{&mu, &buf}, nil))
	c := newFakeClock("2026-02-01T00:59:00Z")
	var calls atomic.Int32
	done := make(chan struct{}, 2)
	s := startScheduler(t, c, WithLogger(logger))
	mustAdd(t, s, "boom", Every(time.Hour), func(context.Context, time.Time) error {
		defer func() { done <- struct{}{} }()
		if calls.Add(1) == 1 {
			panic("kaboom")
		}
		return nil
	})
	c.settle(t)
	c.Advance(time.Minute)
	<-done
	c.settle(t)
	c.Advance(time.Hour)
	<-done
	if calls.Load() != 2 {
		t.Fatalf("calls = %d, want 2 (the scheduler must survive a panic)", calls.Load())
	}
	mu.Lock()
	defer mu.Unlock()
	if !bytes.Contains(buf.Bytes(), []byte("schedule_id=boom")) || !bytes.Contains(buf.Bytes(), []byte("kaboom")) {
		t.Fatalf("panic not logged with the entry id:\n%s", buf.String())
	}
}

type lockedWriter struct {
	mu *sync.Mutex
	w  *bytes.Buffer
}

func (l lockedWriter) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Write(p)
}

func TestSchedulerStopCancelsRuns(t *testing.T) {
	c := newFakeClock("2026-02-01T00:59:00Z")
	started := make(chan struct{})
	s := New(withClock(c))
	mustAdd(t, s, "long", Every(time.Hour), func(ctx context.Context, _ time.Time) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	})
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	c.settle(t)
	c.Advance(time.Minute)
	<-started
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := s.Stop(ctx); err != nil {
		t.Fatalf("stop: %v", err)
	}
	if err := s.Stop(ctx); err != nil {
		t.Fatalf("second stop: %v", err)
	}
	if err := s.Start(context.Background()); err == nil {
		t.Fatal("restart after Stop: want an error")
	}
	if err := s.Add("x", Every(time.Hour), func(context.Context, time.Time) error { return nil }); err == nil {
		t.Fatal("Add after Stop: want an error")
	}
}

func TestSchedulerStopHonoursDeadline(t *testing.T) {
	c := newFakeClock("2026-02-01T00:59:00Z")
	started := make(chan struct{})
	release := make(chan struct{})
	s := New(withClock(c))
	mustAdd(t, s, "stubborn", Every(time.Hour), func(context.Context, time.Time) error {
		close(started)
		<-release // ignores ctx
		return nil
	})
	if err := s.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	c.settle(t)
	c.Advance(time.Minute)
	<-started
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := s.Stop(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("stop = %v, want DeadlineExceeded", err)
	}
	close(release)
}

type flakyStore struct {
	Store
	failures atomic.Int32
}

func (f *flakyStore) Claim(ctx context.Context, id string, at time.Time) (bool, error) {
	if f.failures.Add(-1) >= 0 {
		return false, errors.New("store unavailable")
	}
	return f.Store.Claim(ctx, id, at)
}

// A store error is retried and does not lose or duplicate the occurrence.
func TestSchedulerRetriesStoreErrors(t *testing.T) {
	c := newFakeClock("2026-02-01T00:59:00Z")
	st := &flakyStore{Store: NewMemoryStore()}
	st.failures.Store(2)
	rec := newRecorder()
	s := startScheduler(t, c, WithStore(st), WithLogger(slog.New(slog.DiscardHandler)))
	mustAdd(t, s, "hourly", Every(time.Hour), rec.fn)
	c.settle(t)
	c.Advance(time.Minute)
	c.settle(t)
	rec.expectNone(t)
	c.Advance(storeRetry)
	c.settle(t)
	rec.expectNone(t)
	c.Advance(storeRetry)
	rec.expect(t, "2026-02-01T01:00:00Z")
	c.settle(t)
	rec.expectNone(t)
}

func TestSchedulerAddValidation(t *testing.T) {
	s := New()
	fn := func(context.Context, time.Time) error { return nil }
	if err := s.Add("", Every(time.Hour), fn); err == nil {
		t.Error("empty id: want an error")
	}
	if err := s.Add("a", nil, fn); err == nil {
		t.Error("nil schedule: want an error")
	}
	if err := s.Add("a", Every(time.Hour), nil); err == nil {
		t.Error("nil func: want an error")
	}
	if err := s.Add("a", Every(time.Hour), fn); err != nil {
		t.Fatal(err)
	}
	if err := s.Add("a", Every(time.Hour), fn); err == nil {
		t.Error("duplicate id: want an error")
	}
	if !s.Remove("a") || s.Remove("a") {
		t.Error("Remove should report true once, then false")
	}
	if err := s.Stop(context.Background()); err != nil {
		t.Errorf("Stop before Start: %v", err)
	}
	for name, f := range map[string]func(){
		"WithStore(nil)": func() { WithStore(nil) },
		"WithMaxWait(0)": func() { WithMaxWait(0) },
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s did not panic", name)
				}
			}()
			f()
		}()
	}
}

// Start and Stop have the shape of neutron.LifecycleHook's OnStart and OnStop.
func TestLifecycleHookShape(t *testing.T) {
	s := New()
	var onStart, onStop func(context.Context) error = s.Start, s.Stop
	_, _ = onStart, onStop
}

// blockingStore holds Claim until released, then fails it, as a store whose
// route disappeared with the entry does.
type blockingStore struct {
	Store
	claiming chan struct{}
	release  chan struct{}
}

func (b *blockingStore) Claim(ctx context.Context, id string, at time.Time) (bool, error) {
	close(b.claiming)
	<-b.release
	return false, errors.New("schedule has no store")
}

// Removing an entry while a tick is in a store call for it does not log the
// store's failure: the entry is gone, and there is nothing to retry.
func TestSchedulerRemoveDuringStoreCallIsQuiet(t *testing.T) {
	var logs bytes.Buffer
	c := newFakeClock("2026-02-01T00:59:00Z")
	st := &blockingStore{Store: NewMemoryStore(), claiming: make(chan struct{}), release: make(chan struct{})}
	s := startScheduler(t, c, WithStore(st), WithLogger(slog.New(slog.NewTextHandler(&logs, nil))))
	mustAdd(t, s, "hourly", Every(time.Hour), newRecorder().fn)
	c.settle(t)
	c.Advance(time.Minute)
	select {
	case <-st.claiming:
	case <-time.After(5 * time.Second):
		t.Fatal("claim never started")
	}
	s.Remove("hourly")
	close(st.release)
	c.settle(t)
	if strings.Contains(logs.String(), "level=ERROR") {
		t.Fatalf("removal during a store call logged an error:\n%s", logs.String())
	}
}
