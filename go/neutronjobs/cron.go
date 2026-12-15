package neutronjobs

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/neutron-build/neutron/go/neutronjobs/scheduler"
)

// ScheduleOption configures one Queue.Schedule call.
type ScheduleOption func(*scheduleOpts)

type scheduleOpts struct {
	id    string
	store scheduler.Store
}

// WithScheduleID sets the schedule's id, its key in the schedule store. The
// default is jobType + " " + spec. Ids must be unique within a Queue and
// stable across restarts; set one to schedule the same job type and spec
// twice, or to keep a schedule's history when its spec changes.
func WithScheduleID(id string) ScheduleOption {
	return func(o *scheduleOpts) { o.id = id }
}

// WithScheduleStore sets where the schedule records claimed occurrences. The
// default is in process memory, private to the schedule: nothing is caught up
// after a restart or after the schedule is cancelled and added again, and
// every replica enqueues every occurrence. Pass
// NewSQLScheduleStore to share claims through the database, so replicas
// enqueue each occurrence once and a restart catches up once; or a
// scheduler.NewFileStore for a single process with a disk.
func WithScheduleStore(st scheduler.Store) ScheduleOption {
	return func(o *scheduleOpts) { o.store = st }
}

// Schedule enqueues a jobType job with payload at every occurrence of spec,
// until ctx is cancelled.
//
// spec is parsed by scheduler.Cron: five-field cron ("30 9 * * 1"), the
// descriptors (@hourly, @daily, @weekly, @monthly, @yearly) or "@every 5m"
// (at least 1s, aligned to the Unix epoch). Times are evaluated in the
// process's local zone (time.Local, which honours $TZ) unless the spec
// starts with CRON_TZ=<IANA zone>:
//
//	"CRON_TZ=America/Los_Angeles 0 6 * * 0" - 06:00 Los Angeles time every Sunday
//
// An unknown zone is an error, and the zone database must be available at run
// time (install tzdata, or blank-import time/tzdata).
//
// Daylight saving follows Vixie cron rules. A spec naming specific hours runs
// once on a fall-back day (at the first of the two instants that show its
// time) and once on a spring-forward day (a skipped time runs at the jump). A
// spec with a wildcard hour ("*/15 * * * *") follows elapsed time.
//
// Each occurrence is claimed in the schedule's store before the job is
// enqueued, so it is enqueued at most once per store. Occurrences missed
// while the process was down or the host was asleep are coalesced: the
// latest one is enqueued once, provided the store remembers an earlier claim
// (the default memory store does not survive a restart). With
// NewSQLScheduleStore, every replica can call Schedule and each occurrence is
// still enqueued once. The job itself is durable once enqueued; an
// occurrence whose enqueue fails is logged and not retried.
//
// All schedules of a Queue share one in-process scheduler, which stops when
// the last schedule's ctx is cancelled. Two calls with the same id (by
// default, the same job type and spec) are an error; use WithScheduleID. An
// id is free again as soon as its schedule's ctx is cancelled.
func (q *Queue) Schedule(ctx context.Context, spec string, jobType string, payload any, opts ...ScheduleOption) error {
	o := scheduleOpts{id: jobType + " " + spec}
	for _, fn := range opts {
		fn(&o)
	}
	sched, err := scheduler.Cron(spec)
	if err != nil {
		return fmt.Errorf("neutronjobs: parse cron %q: %w", spec, err)
	}
	// Fail now, not at every occurrence, on a payload that cannot be stored.
	if _, err := json.Marshal(payload); err != nil {
		return fmt.Errorf("neutronjobs: schedule %q: marshal payload: %w", o.id, err)
	}
	enqueue := func(ctx context.Context, _ time.Time) error {
		_, err := Enqueue(ctx, q, jobType, payload)
		return err
	}
	return q.schedules.add(ctx, q, o.id, o.store, sched, enqueue)
}

// queueSchedules is the per-queue scheduler behind Schedule. It starts with
// the first schedule and stops when the last one is cancelled.
type queueSchedules struct {
	mu     sync.Mutex
	s      *scheduler.Scheduler
	routes *routedStore
	regs   map[string]*scheduleReg // live schedules by id
}

// scheduleReg is one Schedule call's registration.
type scheduleReg struct {
	ctx    context.Context
	s      *scheduler.Scheduler
	routes *routedStore
}

func (qs *queueSchedules) add(ctx context.Context, q *Queue, id string, st scheduler.Store, sched scheduler.Schedule, fn scheduler.Func) error {
	logger := q.logger
	if logger == nil {
		logger = slog.Default()
	}
	if st == nil {
		// Private to this schedule, so its history goes with it: adding the
		// id again later starts afresh rather than catching up the gap.
		st = scheduler.NewMemoryStore()
	}
	qs.mu.Lock()
	if qs.regs == nil {
		qs.regs = make(map[string]*scheduleReg)
	}
	// A schedule with this id whose context has ended is removed now, not
	// when its cleanup goroutine gets to run, so the id can be reused at
	// once.
	if prev, ok := qs.regs[id]; ok && prev.ctx.Err() != nil {
		qs.removeLocked(id, prev)
	}
	if qs.s == nil {
		qs.routes = &routedStore{by: make(map[string]scheduler.Store)}
		qs.s = scheduler.New(scheduler.WithStore(qs.routes), scheduler.WithLogger(logger))
		if err := qs.s.Start(context.Background()); err != nil {
			qs.s = nil
			qs.mu.Unlock()
			return fmt.Errorf("neutronjobs: start scheduler: %w", err)
		}
	}
	s, routes := qs.s, qs.routes
	routes.set(id, st)
	if err := s.Add(id, sched, fn); err != nil {
		routes.del(id)
		qs.mu.Unlock()
		return fmt.Errorf("neutronjobs: schedule %q: %w (use WithScheduleID to schedule it twice)", id, err)
	}
	reg := &scheduleReg{ctx: ctx, s: s, routes: routes}
	qs.regs[id] = reg
	qs.mu.Unlock()

	go func() {
		<-ctx.Done()
		qs.mu.Lock()
		if qs.regs[id] != reg {
			qs.mu.Unlock() // already removed by a later Schedule with this id
			return
		}
		qs.removeLocked(id, reg)
		last := qs.s == s && len(s.Entries()) == 0
		if last {
			qs.s, qs.routes = nil, nil
		}
		qs.mu.Unlock()
		if last {
			stopCtx, cancel := context.WithTimeout(context.Background(), terminalWriteTimeout)
			defer cancel()
			if err := s.Stop(stopCtx); err != nil {
				logger.Warn("schedule stop timed out", "error", err)
			}
		}
	}()
	return nil
}

// removeLocked removes a schedule's entry and route. qs.mu must be held. The
// entry goes first: a tick already in a store call for it then sees it
// removed and does not report the missing route.
func (qs *queueSchedules) removeLocked(id string, reg *scheduleReg) {
	reg.s.Remove(id)
	reg.routes.del(id)
	delete(qs.regs, id)
}

// routedStore lets one scheduler use a different store per entry.
type routedStore struct {
	mu sync.RWMutex
	by map[string]scheduler.Store
}

func (r *routedStore) set(id string, st scheduler.Store) {
	r.mu.Lock()
	r.by[id] = st
	r.mu.Unlock()
}

func (r *routedStore) del(id string) {
	r.mu.Lock()
	delete(r.by, id)
	r.mu.Unlock()
}

func (r *routedStore) get(id string) (scheduler.Store, error) {
	r.mu.RLock()
	st, ok := r.by[id]
	if !ok {
		// The scheduler's second key for an entry (see "Clock steps" in
		// package scheduler) lives in the entry's store.
		if base, cut := strings.CutSuffix(id, scheduler.ClockStepSuffix); cut {
			st, ok = r.by[base]
		}
	}
	r.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("neutronjobs: schedule %q has no store", id)
	}
	return st, nil
}

func (r *routedStore) Last(ctx context.Context, id string) (time.Time, error) {
	st, err := r.get(id)
	if err != nil {
		return time.Time{}, err
	}
	return st.Last(ctx, id)
}

func (r *routedStore) Claim(ctx context.Context, id string, at time.Time) (bool, error) {
	st, err := r.get(id)
	if err != nil {
		return false, err
	}
	return st.Claim(ctx, id, at)
}
