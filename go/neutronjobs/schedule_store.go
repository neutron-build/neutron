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

// NewSQLScheduleStore returns a scheduler.Store kept in the _neutron_schedules
// table, which Queue.EnsureSchema creates. Processes that share the database
// and use this store run each occurrence of a schedule once between them, so
// every replica of a service can call Queue.Schedule and the job is still
// enqueued once per occurrence.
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
