package neutronjobs

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"

	cron "github.com/robfig/cron/v3"
)

// Schedule registers a recurring job. The expression is a standard cron spec
// parsed by robfig/cron, supporting:
//
//	"*/5 * * * *"  - every 5 minutes
//	"30 9 * * 1"   - 09:30 every Monday (real field semantics, not an interval)
//	"@every 5m"    - interval-based
//	"@daily", "@hourly", "@weekly", "@monthly" - descriptors
//
// Unlike the previous implementation (which mapped every expression to a fixed
// interval and could only handle a few patterns), this fires at the correct
// next activation time computed from the schedule.
//
// Processes that share a database and register the same schedule enqueue each
// tick once between them, not once each: a rolling deploy runs the old and new
// process side by side, and a scaled-out service runs several for good. "The
// same schedule" means the same spec, job type and JSON payload, so schedules
// that differ in any of these stay independent, and registering an identical
// one twice has no further effect. Processes must agree on their time zone for
// field specs such as "30 9 * * 1" to name the same instant.
//
// "@every" ticks fall on multiples of the interval rather than counting from
// when the process started, because two processes would otherwise never agree on
// a tick. The first one can therefore arrive sooner than a full interval.
//
// A tick is recognised by its row, so deleting finished jobs within moments of
// their completion can let a slower process enqueue the same tick again.
func (q *Queue) Schedule(ctx context.Context, spec string, jobType string, payload any) error {
	schedule, err := cron.ParseStandard(spec)
	if err != nil {
		return fmt.Errorf("neutronjobs: parse cron %q: %w", spec, err)
	}

	go func() {
		for {
			now := time.Now()
			next := nextFire(schedule, now)
			if next.IsZero() {
				// No future activation (shouldn't happen for valid specs).
				return
			}
			timer := time.NewTimer(next.Sub(now))
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
				if _, err := q.enqueueTick(ctx, spec, jobType, payload, next); err != nil {
					q.logger.Error("schedule enqueue failed", "job_type", jobType, "error", err)
				}
			}
		}
	}()

	return nil
}

// nextFire is the next activation after now. A constant-delay schedule fires on
// multiples of its delay, so every process computes the same instant.
func nextFire(schedule cron.Schedule, now time.Time) time.Time {
	if every, ok := schedule.(cron.ConstantDelaySchedule); ok {
		return now.Truncate(every.Delay).Add(every.Delay)
	}
	return schedule.Next(now)
}

// enqueueTick enqueues one activation and reports whether this process was the
// one that did; false means another process already had.
func (q *Queue) enqueueTick(ctx context.Context, spec, jobType string, payload any, slot time.Time) (bool, error) {
	data, err := json.Marshal(payload)
	if err != nil {
		return false, fmt.Errorf("neutronjobs: marshal payload: %w", err)
	}
	n, err := q.insertJob(ctx, insertTickSQL, tickID(spec, jobType, data, slot), jobType, data, jobOpts{})
	return n > 0, err
}

// tickID names one activation of one schedule. The parts are hashed as a JSON
// array so that no two different schedules can run together into one id.
func tickID(spec, jobType string, payload []byte, slot time.Time) string {
	parts, _ := json.Marshal([]string{spec, jobType, string(payload), slot.UTC().Format(time.RFC3339Nano)})
	sum := sha256.Sum256(parts)
	return "cron_" + hex.EncodeToString(sum[:])
}
