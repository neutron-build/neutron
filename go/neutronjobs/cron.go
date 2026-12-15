package neutronjobs

import (
	"context"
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
// Activation times are computed in the process's local time zone (time.Local,
// which honours $TZ) unless the spec starts with a CRON_TZ= (or TZ=) prefix
// naming an IANA zone:
//
//	"CRON_TZ=Europe/London 0 3 * * 0" - 03:00 London time every Sunday
//
// An unknown zone is a parse error. The zone database must be available at
// run time: minimal images need tzdata installed or a blank import of
// time/tzdata. Across a DST change robfig/cron follows the zone's wall clock:
// an occurrence inside a spring-forward gap is skipped for that day, and one
// inside a fall-back overlap fires twice (once per instant that shows that
// wall-clock time). Jobs that must not repeat, such as backups, should be
// idempotent or be scheduled outside the zone's DST transition window: the
// wall-clock times its changes skip or repeat, which differ by zone (some
// zones change at midnight, and some shift by 30 minutes).
//
// Each call starts its own in-process timer. Schedule does not deduplicate
// across processes: two replicas that both call it enqueue the job twice per
// activation, and an activation that falls while no process is running is
// not replayed.
//
// Unlike the previous implementation (which mapped every expression to a fixed
// interval and could only handle a few patterns), this fires at the correct
// next activation time computed from the schedule.
func (q *Queue) Schedule(ctx context.Context, spec string, jobType string, payload any) error {
	schedule, err := cron.ParseStandard(spec)
	if err != nil {
		return fmt.Errorf("neutronjobs: parse cron %q: %w", spec, err)
	}

	go func() {
		for {
			now := time.Now()
			next := schedule.Next(now)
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
				if _, err := Enqueue(ctx, q, jobType, payload); err != nil {
					q.logger.Error("schedule enqueue failed", "job_type", jobType, "error", err)
				}
			}
		}
	}()

	return nil
}
