// Package scheduler runs recurring work in process, with no database.
//
// A Scheduler holds entries, each an id, a Schedule and a Func. Before an
// occurrence runs it is claimed in a Store, so each occurrence runs at most
// once: a crash mid-run is not replayed, a restart does not repeat what was
// claimed, and schedulers that share a Store (one MemoryStore in a process,
// or the SQL store in neutronjobs across replicas) run it once between them.
// For at-least-once work, have the Func enqueue a durable job.
//
// The package imports only the standard library and robfig/cron. It never
// imports a database driver, so a binary that only needs a timer does not
// link one.
//
// Semantics:
//
//   - Cron schedules follow Vixie cron DST rules; see Cron. Every is pure
//     elapsed time.
//   - Waits are capped at MaxWait (default 30s), and the next occurrence is
//     recomputed from the wall clock after every wake, so a host suspend or a
//     clock step cannot strand a long timer.
//   - Missed occurrences (process down, host asleep) coalesce to the latest
//     one that is due. CatchUpOnce, the default, runs it once, subject to
//     WithMaxLateness; CatchUpNone claims it without running it. An entry with
//     no stored history never back-fills: its first occurrence is the first
//     one after it is loaded.
//   - A Func that panics is recovered and logged with the entry id. The
//     context passed to a Func is cancelled by Stop.
//
// Start and Stop have the shape of a neutron.LifecycleHook's OnStart and
// OnStop:
//
//	neutron.WithLifecycle(neutron.LifecycleHook{
//		Name: "scheduler", OnStart: s.Start, OnStop: s.Stop,
//	})
package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"
)

// Func is the work run for one occurrence. occurrence is the scheduled
// instant, not the time the run started, so a catch-up run knows which slot
// it is filling.
type Func func(ctx context.Context, occurrence time.Time) error

// CatchUp selects what happens to an occurrence that was missed because the
// process was down or the host was asleep.
type CatchUp int

const (
	// CatchUpOnce runs the latest missed occurrence once; earlier missed ones
	// are skipped. This is the default.
	CatchUpOnce CatchUp = iota
	// CatchUpNone claims the latest missed occurrence without running it.
	CatchUpNone
)

// Entry is a snapshot of one scheduled entry.
type Entry struct {
	ID          string
	Next        time.Time // zero before the entry's history is loaded, or when the schedule has ended
	LastClaimed time.Time // zero when nothing has been claimed
	Running     bool
}

// Option configures a Scheduler.
type Option func(*Scheduler)

// WithStore sets where claimed occurrences are recorded. The default is a
// NewMemoryStore private to this Scheduler. It panics on nil.
func WithStore(st Store) Option {
	if st == nil {
		panic("scheduler: WithStore(nil)")
	}
	return func(s *Scheduler) { s.store = st }
}

// WithLogger sets the logger. The default is slog.Default().
func WithLogger(l *slog.Logger) Option {
	return func(s *Scheduler) {
		if l != nil {
			s.logger = l
		}
	}
}

// WithMaxWait caps how long the scheduler sleeps before it re-reads the wall
// clock. The default is 30s. It panics if d is not positive.
func WithMaxWait(d time.Duration) Option {
	if d <= 0 {
		panic(fmt.Sprintf("scheduler: WithMaxWait(%v): duration must be positive", d))
	}
	return func(s *Scheduler) { s.maxWait = d }
}

// withClock replaces the clock; tests use it to simulate suspends and jumps.
func withClock(c clock) Option {
	return func(s *Scheduler) { s.clock = c }
}

// EntryOption configures one entry.
type EntryOption func(*entry)

// WithCatchUp sets the missed-occurrence policy. The default is CatchUpOnce.
func WithCatchUp(c CatchUp) EntryOption {
	return func(e *entry) { e.catchUp = c }
}

// WithMaxLateness makes an occurrence that is more than d late be claimed but
// not run, for work that is pointless once stale. Zero (the default) means no
// limit.
func WithMaxLateness(d time.Duration) EntryOption {
	return func(e *entry) { e.maxLateness = d }
}

// AllowOverlap lets an occurrence run while the entry's previous run is still
// going. By default such an occurrence is claimed, skipped and logged.
func AllowOverlap() EntryOption {
	return func(e *entry) { e.allowOverlap = true }
}

const (
	defaultMaxWait = 30 * time.Second

	// onTimeWindow is how late an occurrence may start and still count as on
	// time rather than missed. The loop normally wakes within milliseconds of
	// an occurrence; anything later than this means it was not running.
	onTimeWindow = time.Minute

	// storeTimeout bounds one Store call so a hung store cannot stop the loop
	// from serving every other entry for ever.
	storeTimeout = 15 * time.Second

	// storeRetry is how soon a failed Store call is retried.
	storeRetry = 5 * time.Second
)

// Scheduler runs entries on their schedules. Create one with New.
type Scheduler struct {
	store   Store
	logger  *slog.Logger
	maxWait time.Duration
	clock   clock

	mu       sync.Mutex
	entries  map[string]*entry
	state    int
	cancel   context.CancelFunc
	loopDone chan struct{}
	wake     chan struct{}
	runs     sync.WaitGroup
}

const (
	stateNew = iota
	stateRunning
	stateStopped
)

type entry struct {
	id           string
	sched        Schedule
	fn           Func
	catchUp      CatchUp
	maxLateness  time.Duration
	allowOverlap bool

	// Guarded by Scheduler.mu.
	loaded      bool
	next        time.Time
	lastClaimed time.Time
	retryAt     time.Time
	running     int
	removed     bool
}

// New returns a stopped Scheduler.
func New(opts ...Option) *Scheduler {
	s := &Scheduler{
		logger:  slog.Default(),
		maxWait: defaultMaxWait,
		clock:   realClock{},
		entries: make(map[string]*entry),
		wake:    make(chan struct{}, 1),
	}
	for _, o := range opts {
		o(s)
	}
	if s.store == nil {
		s.store = NewMemoryStore()
	}
	return s
}

// Add registers an entry. id is its key in the Store, so it must stay the
// same across restarts and must be unique within the Scheduler. Entries may
// be added before or after Start.
func (s *Scheduler) Add(id string, sched Schedule, fn Func, opts ...EntryOption) error {
	if strings.TrimSpace(id) == "" {
		return errors.New("scheduler: entry id is empty")
	}
	if sched == nil {
		return fmt.Errorf("scheduler: entry %q has a nil Schedule", id)
	}
	if fn == nil {
		return fmt.Errorf("scheduler: entry %q has a nil Func", id)
	}
	e := &entry{id: id, sched: sched, fn: fn}
	for _, o := range opts {
		o(e)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state == stateStopped {
		return errors.New("scheduler: Add after Stop")
	}
	if _, dup := s.entries[id]; dup {
		return fmt.Errorf("scheduler: entry %q already exists", id)
	}
	s.entries[id] = e
	s.poke()
	return nil
}

// Remove unregisters an entry and reports whether it existed. A run already
// in progress continues; its context is cancelled only by Stop.
func (s *Scheduler) Remove(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.entries[id]
	if ok {
		e.removed = true
		delete(s.entries, id)
		s.poke()
	}
	return ok
}

// Entries returns a snapshot of every entry, sorted by id.
func (s *Scheduler) Entries() []Entry {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Entry, 0, len(s.entries))
	for _, e := range s.entries {
		out = append(out, Entry{ID: e.id, Next: e.next, LastClaimed: e.lastClaimed, Running: e.running > 0})
	}
	slices.SortFunc(out, func(a, b Entry) int { return strings.Compare(a.ID, b.ID) })
	return out
}

// Start begins scheduling in the background and returns at once. ctx bounds
// only the start itself: the scheduler keeps running until Stop. A Scheduler
// can be started once.
func (s *Scheduler) Start(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state != stateNew {
		return errors.New("scheduler: already started or stopped")
	}
	runCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	s.cancel = cancel
	s.loopDone = make(chan struct{})
	s.state = stateRunning
	go s.loop(runCtx)
	return nil
}

// Stop cancels the context of every running Func and waits for them and the
// scheduling loop to return, or for ctx to end, whichever is first. It is safe
// to call more than once, and before Start.
func (s *Scheduler) Stop(ctx context.Context) error {
	s.mu.Lock()
	prev := s.state
	s.state = stateStopped
	cancel, loopDone := s.cancel, s.loopDone
	s.mu.Unlock()
	if prev == stateNew || cancel == nil {
		return nil
	}
	cancel()
	done := make(chan struct{})
	go func() {
		<-loopDone
		s.runs.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("scheduler: stop: runs still active: %w", ctx.Err())
	}
}

// poke wakes the loop so it re-reads entries. Caller holds s.mu or not; the
// channel send never blocks.
func (s *Scheduler) poke() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// now is the wall clock without a monotonic reading. Occurrences are wall
// clock instants; after a suspend the monotonic clock has not advanced, and a
// comparison that used it would think no time had passed.
func (s *Scheduler) now() time.Time { return s.clock.Now().Round(0) }

func (s *Scheduler) loop(ctx context.Context) {
	defer close(s.loopDone)
	for {
		wait := s.tick(ctx)
		if ctx.Err() != nil {
			return
		}
		fired, stop := s.clock.After(wait)
		select {
		case <-ctx.Done():
			stop()
			return
		case <-fired:
		case <-s.wake:
			stop()
		}
	}
}

// tick handles every due entry once and returns how long to sleep, never more
// than maxWait.
func (s *Scheduler) tick(ctx context.Context) time.Duration {
	s.mu.Lock()
	entries := make([]*entry, 0, len(s.entries))
	for _, e := range s.entries {
		entries = append(entries, e)
	}
	s.mu.Unlock()
	slices.SortFunc(entries, func(a, b *entry) int { return strings.Compare(a.id, b.id) })

	for _, e := range entries {
		if ctx.Err() != nil {
			return 0
		}
		s.handle(ctx, e)
	}

	now := s.now()
	wake := now.Add(s.maxWait)
	s.mu.Lock()
	for _, e := range s.entries {
		switch {
		case !e.retryAt.IsZero():
			if e.retryAt.Before(wake) {
				wake = e.retryAt
			}
		case !e.next.IsZero():
			if e.next.Before(wake) {
				wake = e.next
			}
		}
	}
	s.mu.Unlock()
	return max(wake.Sub(now), 0)
}

func (s *Scheduler) handle(ctx context.Context, e *entry) {
	now := s.now()
	s.mu.Lock()
	if e.removed || (!e.retryAt.IsZero() && now.Before(e.retryAt)) {
		s.mu.Unlock()
		return
	}
	e.retryAt = time.Time{}
	loaded, next := e.loaded, e.next
	s.mu.Unlock()

	if !loaded {
		last, err := s.storeLast(ctx, e.id)
		if err != nil {
			s.retryLater(e, now, "read schedule history", err)
			return
		}
		if last.IsZero() {
			next = e.sched.Next(now) // no history: never back-fill
		} else {
			next = e.sched.Next(last)
		}
		s.mu.Lock()
		e.loaded, e.lastClaimed, e.next = true, last, next
		s.mu.Unlock()
	}
	if next.IsZero() || now.Before(next) {
		return
	}

	due := latestDue(e.sched, next, now)
	claimed, err := s.storeClaim(ctx, e.id, due)
	if err != nil {
		s.retryLater(e, now, "claim occurrence", err)
		return
	}
	following := e.sched.Next(due)
	if !following.IsZero() && !following.After(due) {
		s.logger.Error("schedule returned an occurrence that is not after the previous one; entry stopped",
			"schedule_id", e.id, "occurrence", due, "next", following)
		following = time.Time{}
	}

	s.mu.Lock()
	e.next = following
	if !claimed {
		s.mu.Unlock()
		s.logger.Debug("occurrence already claimed elsewhere", "schedule_id", e.id, "occurrence", due)
		return
	}
	e.lastClaimed = due
	late := now.Sub(due)
	switch {
	case e.maxLateness > 0 && late > e.maxLateness:
		s.mu.Unlock()
		s.logger.Info("occurrence claimed but not run: later than its max lateness",
			"schedule_id", e.id, "occurrence", due, "late", late)
		return
	case late > onTimeWindow && e.catchUp == CatchUpNone:
		s.mu.Unlock()
		s.logger.Info("missed occurrence claimed but not run (CatchUpNone)",
			"schedule_id", e.id, "occurrence", due, "late", late)
		return
	case e.running > 0 && !e.allowOverlap:
		s.mu.Unlock()
		s.logger.Warn("occurrence skipped: previous run still active",
			"schedule_id", e.id, "occurrence", due)
		return
	}
	e.running++
	s.runs.Add(1)
	s.mu.Unlock()

	if late > onTimeWindow {
		s.logger.Info("running missed occurrence once (catch-up)", "schedule_id", e.id, "occurrence", due, "late", late)
	}
	go s.run(ctx, e, due)
}

func (s *Scheduler) run(ctx context.Context, e *entry, occurrence time.Time) {
	defer s.runs.Done()
	defer func() {
		s.mu.Lock()
		e.running--
		s.mu.Unlock()
	}()
	defer func() {
		if r := recover(); r != nil {
			s.logger.Error("scheduled run panicked", "schedule_id", e.id, "occurrence", occurrence, "panic", r)
		}
	}()
	if err := e.fn(ctx, occurrence); err != nil && ctx.Err() == nil {
		s.logger.Error("scheduled run failed", "schedule_id", e.id, "occurrence", occurrence, "error", err)
	}
}

func (s *Scheduler) retryLater(e *entry, now time.Time, what string, err error) {
	s.mu.Lock()
	e.retryAt = now.Add(min(storeRetry, s.maxWait))
	s.mu.Unlock()
	s.logger.Error("schedule store call failed; will retry", "schedule_id", e.id, "op", what, "error", err)
}

func (s *Scheduler) storeLast(ctx context.Context, id string) (time.Time, error) {
	ctx, cancel := context.WithTimeout(ctx, storeTimeout)
	defer cancel()
	return s.store.Last(ctx, id)
}

func (s *Scheduler) storeClaim(ctx context.Context, id string, at time.Time) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, storeTimeout)
	defer cancel()
	return s.store.Claim(ctx, id, at)
}

// latestDue returns the latest occurrence at or before now, given first, an
// occurrence known to be at or before now. It probes backwards from now with
// a doubling window rather than stepping forward from first, so the work is
// bounded by the schedule's period, not by how long the process was down.
func latestDue(sched Schedule, first, now time.Time) time.Time {
	if n := sched.Next(first); n.IsZero() || n.After(now) {
		return first
	}
	for w := time.Minute; ; w *= 2 {
		p := now.Add(-w)
		if !p.After(first) {
			p = first
		}
		if o := sched.Next(p); !o.IsZero() && !o.After(now) {
			// Every occurrence in (p, now] lies in a window no wider than the
			// previous probe found empty, so this walk is short.
			for {
				n := sched.Next(o)
				if n.IsZero() || n.After(now) {
					return o
				}
				o = n
			}
		}
		if p.Equal(first) {
			return first
		}
	}
}

// clock is the time source; tests replace it.
type clock interface {
	Now() time.Time
	// After returns a channel that fires after d and a function that stops it.
	After(d time.Duration) (<-chan time.Time, func() bool)
}

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }

func (realClock) After(d time.Duration) (<-chan time.Time, func() bool) {
	t := time.NewTimer(d)
	return t.C, t.Stop
}
