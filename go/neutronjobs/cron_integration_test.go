package neutronjobs

import (
	"context"
	"sync"
	"testing"
	"time"
)

func countJobs(t *testing.T, q *Queue, jobType string) int {
	t.Helper()
	var n int
	if err := q.client.Pool().QueryRow(context.Background(),
		"SELECT COUNT(*) FROM _neutron_jobs WHERE job_type = $1", jobType).Scan(&n); err != nil {
		t.Fatalf("count jobs: %v", err)
	}
	return n
}

func TestIntegrationTickIsEnqueuedOnceAcrossProcesses(t *testing.T) {
	first, ctx := testQueue(t)
	second, _ := testQueue(t)
	jobType := uniqueType(t)
	slot := time.Now().Truncate(time.Minute)

	var wg sync.WaitGroup
	var mu sync.Mutex
	inserted := 0
	for i := 0; i < 16; i++ {
		q := first
		if i%2 == 1 {
			q = second
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			ok, err := q.enqueueTick(ctx, "@every 1m", jobType, "p", slot)
			if err != nil {
				t.Errorf("enqueue tick: %v", err)
			}
			if ok {
				mu.Lock()
				inserted++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if inserted != 1 || countJobs(t, first, jobType) != 1 {
		t.Fatalf("one tick gave %d inserts and %d rows, want 1 and 1", inserted, countJobs(t, first, jobType))
	}

	// A different payload is a different schedule, and the next slot a new tick.
	for _, tick := range []struct {
		payload string
		slot    time.Time
	}{{"other", slot}, {"p", slot.Add(time.Minute)}} {
		if ok, err := second.enqueueTick(ctx, "@every 1m", jobType, tick.payload, tick.slot); err != nil || !ok {
			t.Fatalf("independent tick %+v: inserted=%v err=%v", tick, ok, err)
		}
	}
	if got := countJobs(t, first, jobType); got != 3 {
		t.Fatalf("rows = %d, want 3", got)
	}
}

func TestIntegrationScheduleSharedByTwoQueuesFiresOncePerTick(t *testing.T) {
	first, ctx := testQueue(t)
	second, _ := testQueue(t)
	jobType := uniqueType(t)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	for _, q := range []*Queue{first, second} {
		if err := q.Schedule(ctx, "@every 1s", jobType, nil); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(3500 * time.Millisecond)
	cancel()
	// 3.5 seconds hold three or four one-second ticks; without deduplication
	// the two queues would have written six or more.
	if got := countJobs(t, first, jobType); got < 2 || got > 4 {
		t.Fatalf("rows = %d, want one per tick (2 to 4)", got)
	}
}
