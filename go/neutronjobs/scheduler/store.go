package scheduler

import (
	"context"
	"sync"
	"time"
)

// Store records, per entry id, the latest occurrence claimed.
//
// Claim is a compare-and-set: it succeeds only if at is after the stored
// value (or nothing is stored), and the record is durable by the time it
// returns true. The scheduler claims an occurrence before it runs it, so the
// Store is what makes each occurrence run at most once, across restarts and,
// when the store is shared, across processes.
//
// Last returns the zero time for an id with no history.
type Store interface {
	Last(ctx context.Context, id string) (time.Time, error)
	Claim(ctx context.Context, id string, at time.Time) (bool, error)
}

// NewMemoryStore returns a Store kept in process memory. History is lost on
// restart, so after a restart nothing is caught up. Schedulers in the same
// process that share one MemoryStore run each occurrence once between them.
func NewMemoryStore() Store {
	return &memoryStore{last: make(map[string]time.Time)}
}

type memoryStore struct {
	mu   sync.Mutex
	last map[string]time.Time
}

func (m *memoryStore) Last(_ context.Context, id string) (time.Time, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.last[id], nil
}

func (m *memoryStore) Claim(_ context.Context, id string, at time.Time) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if prev, ok := m.last[id]; ok && !at.After(prev) {
		return false, nil
	}
	m.last[id] = at
	return true, nil
}
