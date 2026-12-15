package neutronjobs

import (
	"context"
	"fmt"
	"time"

	"github.com/neutron-build/neutron/go/neutronjobs/scheduler"
	"github.com/neutron-build/neutron/go/nucleus"
)

// createSchedulesSQL is run by Queue.EnsureSchema. One row per schedule id
// holds the latest occurrence any process has claimed.
const createSchedulesSQL = `CREATE TABLE IF NOT EXISTS _neutron_schedules (
	id TEXT PRIMARY KEY,
	last_occurrence TIMESTAMPTZ NOT NULL,
	updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
)`

// claimScheduleSQL is the whole claim, in one statement. The conditional
// upsert writes only when the new occurrence is later than the stored one, so
// it returns a row exactly when this caller won the occurrence; any number of
// replicas can race on it and one wins.
const claimScheduleSQL = `INSERT INTO _neutron_schedules (id, last_occurrence) VALUES ($1, $2)
ON CONFLICT (id) DO UPDATE SET last_occurrence = EXCLUDED.last_occurrence, updated_at = NOW()
  WHERE _neutron_schedules.last_occurrence < EXCLUDED.last_occurrence
RETURNING id`

const lastScheduleSQL = `SELECT last_occurrence FROM _neutron_schedules WHERE id = $1`

// nowSQL reads the database's clock, the reference every replica's claims are
// checked against.
const nowSQL = `SELECT NOW()`

// NewSQLScheduleStore returns a scheduler.Store kept in the _neutron_schedules
// table, which Queue.EnsureSchema creates. Processes that share the database
// and use this store run each occurrence of a schedule once between them, so
// every replica of a service can call Queue.Schedule and the job is still
// enqueued once per occurrence.
//
// A claim later than the database's clock plus scheduler.ClockTolerance is
// refused with scheduler.ErrClockAhead: a replica whose clock runs ahead
// would otherwise claim occurrences in the future, and no replica could
// claim anything before them until real time caught up. The scheduler logs
// such an occurrence and skips it, and the replicas with a correct clock run
// it. A future claim already in the table (from an earlier version, or from
// a database whose own clock was wrong) is handled by the scheduler; see
// "Clock steps" in package scheduler. The scheduler then also uses a second
// row, the schedule's id followed by scheduler.ClockStepSuffix.
//
// Occurrences are stored at microsecond precision, the precision of
// TIMESTAMPTZ; cron occurrences fall on whole minutes.
func NewSQLScheduleStore(client *nucleus.Client) scheduler.Store {
	return &sqlScheduleStore{client: client}
}

type sqlScheduleStore struct {
	client *nucleus.Client
}

func (s *sqlScheduleStore) Last(ctx context.Context, id string) (time.Time, error) {
	rows, err := s.client.Pool().Query(ctx, lastScheduleSQL, id)
	if err != nil {
		return time.Time{}, fmt.Errorf("neutronjobs: read schedule %q: %w", id, err)
	}
	defer rows.Close()
	var last time.Time
	if rows.Next() {
		if err := rows.Scan(&last); err != nil {
			return time.Time{}, fmt.Errorf("neutronjobs: scan schedule %q: %w", id, err)
		}
	}
	if err := rows.Err(); err != nil {
		return time.Time{}, fmt.Errorf("neutronjobs: read schedule %q: %w", id, err)
	}
	return last, nil
}

func (s *sqlScheduleStore) Claim(ctx context.Context, id string, at time.Time) (bool, error) {
	var dbNow time.Time
	if err := s.client.Pool().QueryRow(ctx, nowSQL).Scan(&dbNow); err != nil {
		return false, fmt.Errorf("neutronjobs: claim schedule %q: read database clock: %w", id, err)
	}
	if at.After(dbNow.Add(scheduler.ClockTolerance)) {
		return false, fmt.Errorf("neutronjobs: claim schedule %q at %s: database clock reads %s: %w",
			id, at.UTC().Format(time.RFC3339), dbNow.UTC().Format(time.RFC3339), scheduler.ErrClockAhead)
	}
	rows, err := s.client.Pool().Query(ctx, claimScheduleSQL, id, at.UTC().Truncate(time.Microsecond))
	if err != nil {
		return false, fmt.Errorf("neutronjobs: claim schedule %q: %w", id, err)
	}
	defer rows.Close()
	won := rows.Next()
	rows.Close()
	if err := rows.Err(); err != nil {
		return false, fmt.Errorf("neutronjobs: claim schedule %q: %w", id, err)
	}
	return won, nil
}
