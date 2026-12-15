package scheduler

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func testStoreCAS(t *testing.T, st Store) {
	t.Helper()
	ctx := context.Background()
	if last, err := st.Last(ctx, "a"); err != nil || !last.IsZero() {
		t.Fatalf("Last of unknown id = %v, %v; want zero", last, err)
	}
	t1, t2 := utc("2026-02-01T01:00:00Z"), utc("2026-02-01T02:00:00Z")
	for _, step := range []struct {
		at   time.Time
		want bool
	}{{t1, true}, {t1, false}, {t2, true}, {t1, false}, {t2, false}} {
		got, err := st.Claim(ctx, "a", step.at)
		if err != nil || got != step.want {
			t.Fatalf("Claim(%v) = %v, %v; want %v", step.at, got, err, step.want)
		}
	}
	if last, _ := st.Last(ctx, "a"); !last.Equal(t2) {
		t.Fatalf("Last = %v, want %v", last, t2)
	}
	if ok, _ := st.Claim(ctx, "b", t1); !ok {
		t.Fatal("ids must be independent")
	}
}

func TestMemoryStoreCompareAndSet(t *testing.T) { testStoreCAS(t, NewMemoryStore()) }

func TestFileStoreCompareAndSet(t *testing.T) {
	st, err := NewFileStore(filepath.Join(t.TempDir(), "s.json"))
	if err != nil {
		t.Fatal(err)
	}
	testStoreCAS(t, st)
}

func TestStoresConcurrentClaimsHaveOneWinner(t *testing.T) {
	file, err := NewFileStore(filepath.Join(t.TempDir(), "s.json"))
	if err != nil {
		t.Fatal(err)
	}
	for name, st := range map[string]Store{"memory": NewMemoryStore(), "file": file} {
		at := utc("2026-02-01T01:00:00Z")
		var wins atomic.Int32
		var wg sync.WaitGroup
		for i := 0; i < 16; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if ok, err := st.Claim(context.Background(), "x", at); err == nil && ok {
					wins.Add(1)
				}
			}()
		}
		wg.Wait()
		if wins.Load() != 1 {
			t.Fatalf("%s: %d winners, want 1", name, wins.Load())
		}
	}
}

func TestFileStorePersistsAcrossReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "s.json")
	st, err := NewFileStore(path)
	if err != nil {
		t.Fatal(err)
	}
	at := utc("2026-02-01T01:00:00Z")
	if ok, err := st.Claim(context.Background(), "backup", at); !ok || err != nil {
		t.Fatalf("claim = %v, %v", ok, err)
	}
	again, err := NewFileStore(path)
	if err != nil {
		t.Fatal(err)
	}
	if last, _ := again.Last(context.Background(), "backup"); !last.Equal(at) {
		t.Fatalf("reopened Last = %v, want %v", last, at)
	}
	if ok, _ := again.Claim(context.Background(), "backup", at); ok {
		t.Fatal("reopened store let the same occurrence be claimed twice")
	}
}

// The claim is on disk before the Func starts: a crash during the run cannot
// cause the occurrence to run again.
func TestFileStoreClaimIsDurableBeforeRun(t *testing.T) {
	path := filepath.Join(t.TempDir(), "s.json")
	st, err := NewFileStore(path)
	if err != nil {
		t.Fatal(err)
	}
	c := newFakeClock("2026-02-01T00:59:00Z")
	onDisk := make(chan time.Time, 1)
	s := startScheduler(t, c, WithStore(st))
	mustAdd(t, s, "backup", Every(time.Hour), func(context.Context, time.Time) error {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Errorf("read store during run: %v", err)
			onDisk <- time.Time{}
			return nil
		}
		var doc fileFormat
		if err := json.Unmarshal(data, &doc); err != nil {
			t.Errorf("parse store during run: %v", err)
		}
		onDisk <- doc.Schedules["backup"]
		return nil
	})
	c.settle(t)
	c.Advance(time.Minute)
	select {
	case got := <-onDisk:
		if !got.Equal(utc("2026-02-01T01:00:00Z")) {
			t.Fatalf("store on disk during run holds %v, want the running occurrence", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("run never happened")
	}
}

// A crash between writing the temp file and renaming it leaves a torn temp
// file next to an intact store; it is ignored and cleaned up.
func TestFileStoreIgnoresTornTempFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "s.json")
	st, err := NewFileStore(path)
	if err != nil {
		t.Fatal(err)
	}
	at := utc("2026-02-01T01:00:00Z")
	if _, err := st.Claim(context.Background(), "backup", at); err != nil {
		t.Fatal(err)
	}
	torn := filepath.Join(dir, "s.json.tmp-123456")
	if err := os.WriteFile(torn, []byte(`{"version":1,"schedules":{"backup":"2026-02-`), 0o644); err != nil {
		t.Fatal(err)
	}
	again, err := NewFileStore(path)
	if err != nil {
		t.Fatalf("open with a torn temp file: %v", err)
	}
	if last, _ := again.Last(context.Background(), "backup"); !last.Equal(at) {
		t.Fatalf("Last = %v, want %v", last, at)
	}
	if _, err := os.Stat(torn); !os.IsNotExist(err) {
		t.Fatalf("torn temp file not removed: %v", err)
	}
}

func TestFileStoreRefusesCorruptFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "s.json")
	if err := os.WriteFile(path, []byte("{not json"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := NewFileStore(path); err == nil {
		t.Fatal("corrupt store opened as empty history")
	}
	if err := os.WriteFile(path, []byte(`{"version":99,"schedules":{}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := NewFileStore(path); err == nil || !strings.Contains(err.Error(), "version") {
		t.Fatalf("unknown version: err = %v", err)
	}
}

func TestFileStoreWriteFailureIsNotAClaim(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "gone")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	st, err := NewFileStore(filepath.Join(dir, "s.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(dir); err != nil {
		t.Fatal(err)
	}
	at := utc("2026-02-01T01:00:00Z")
	if ok, err := st.Claim(context.Background(), "x", at); ok || err == nil {
		t.Fatalf("claim with an unwritable directory = %v, %v; want false and an error", ok, err)
	}
	if last, _ := st.Last(context.Background(), "x"); !last.IsZero() {
		t.Fatalf("failed claim left Last = %v", last)
	}
}
