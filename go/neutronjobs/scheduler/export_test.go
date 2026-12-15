package scheduler

import (
	"context"
	"testing"
	"time"
)

// Exports for the external tests in this directory (package scheduler_test),
// which drive the scheduler's fake clock against stores from packages that
// import this one, such as neutronjobs's SQL store.

type FakeClock = fakeClock

func NewFakeClock(start string) *FakeClock { return newFakeClock(start) }

// NewFakeClockAt starts a fake clock at t.
func NewFakeClockAt(t time.Time) *FakeClock {
	return &fakeClock{now: t, armed: make(chan time.Duration, 1024)}
}

func WithClock(c *FakeClock) Option { return withClock(c) }

func (c *fakeClock) Settle(t *testing.T) time.Duration { return c.settle(t) }

type Recorder = recorder

func NewRecorder() *Recorder { return newRecorder() }

func (r *recorder) Fn(ctx context.Context, at time.Time) error { return r.fn(ctx, at) }

func (r *recorder) ExpectAt(t *testing.T, want time.Time) {
	t.Helper()
	r.expect(t, want.UTC().Format(time.RFC3339Nano))
}

func (r *recorder) ExpectNone(t *testing.T) { t.Helper(); r.expectNone(t) }
