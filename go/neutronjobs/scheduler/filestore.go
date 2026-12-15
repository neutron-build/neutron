package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// NewFileStore returns a Store kept in one JSON file at path, for a single
// process that has a disk but no database. The file is created on the first
// claim; its directory must exist.
//
// Each successful Claim writes the whole file to a temporary file in the same
// directory, fsyncs it, renames it over path and fsyncs the directory, so a
// claim that returned true survives a crash and a crash mid-write leaves the
// previous file intact. Where the platform or file system cannot fsync a
// directory (Windows, and file systems that answer EINVAL or ENOTSUP), that
// last step is skipped and the rename is as durable as the platform makes it.
// Leftover temporary files from such a crash are ignored and removed when the
// store is opened. A file that exists but cannot be
// parsed is an error rather than an empty history, since treating it as empty
// would silently re-arm every schedule.
//
// The store caches the file and assumes it is the only writer: do not open
// the same path from two stores or two processes. Use a shared database store
// for more than one process.
func NewFileStore(path string) (Store, error) {
	st := &fileStore{path: path, last: make(map[string]time.Time), syncDir: syncDir}
	if err := st.load(); err != nil {
		return nil, err
	}
	return st, nil
}

type fileStore struct {
	mu   sync.Mutex
	path string
	last map[string]time.Time

	// syncDir makes a rename in a directory durable; tests replace it.
	syncDir func(dir string) error
	// trace, when set, records the steps of a write (tests).
	trace func(step string)
}

func (f *fileStore) step(name string) {
	if f.trace != nil {
		f.trace(name)
	}
}

// fileFormat is the on-disk shape: a version and id → RFC 3339 instant.
type fileFormat struct {
	Version   int                  `json:"version"`
	Schedules map[string]time.Time `json:"schedules"`
}

const fileFormatVersion = 1

// tempPrefix starts the name of every temporary file this store writes;
// os.CreateTemp replaces the "*" in tempPrefix()+"*" with decimal digits.
func (f *fileStore) tempPrefix() string { return filepath.Base(f.path) + ".tmp-" }

// isOwnTemp reports whether name is a temporary file this store wrote: its
// prefix followed by the digits os.CreateTemp chose. A name that merely
// starts with the prefix may belong to another store in the same directory
// ("s.json.tmp-x" is a valid path of its own).
func (f *fileStore) isOwnTemp(name string) bool {
	rest, ok := strings.CutPrefix(name, f.tempPrefix())
	if !ok || rest == "" {
		return false
	}
	for _, r := range rest {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

func (f *fileStore) load() error {
	// List the directory rather than glob it: the path may contain glob
	// metacharacters ("[", "*", "?").
	dir := filepath.Dir(f.path)
	if entries, err := os.ReadDir(dir); err == nil {
		for _, e := range entries {
			if !e.IsDir() && f.isOwnTemp(e.Name()) {
				_ = os.Remove(filepath.Join(dir, e.Name()))
			}
		}
	}
	data, err := os.ReadFile(f.path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("scheduler: read %s: %w", f.path, err)
	}
	var doc fileFormat
	if err := json.Unmarshal(data, &doc); err != nil {
		return fmt.Errorf("scheduler: parse %s: %w", f.path, err)
	}
	if doc.Version != fileFormatVersion {
		return fmt.Errorf("scheduler: %s has version %d, want %d", f.path, doc.Version, fileFormatVersion)
	}
	for id, at := range doc.Schedules {
		f.last[id] = at
	}
	return nil
}

func (f *fileStore) Last(_ context.Context, id string) (time.Time, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.last[id], nil
}

func (f *fileStore) Claim(ctx context.Context, id string, at time.Time) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	prev, had := f.last[id]
	if had && !at.After(prev) {
		return false, nil
	}
	f.last[id] = at
	if err := f.persist(); err != nil {
		// Not durable, so not claimed: restore the old value so a retry can
		// claim the same occurrence.
		if had {
			f.last[id] = prev
		} else {
			delete(f.last, id)
		}
		return false, err
	}
	return true, nil
}

func (f *fileStore) persist() error {
	data, err := json.MarshalIndent(fileFormat{Version: fileFormatVersion, Schedules: f.last}, "", "  ")
	if err != nil {
		return fmt.Errorf("scheduler: encode store: %w", err)
	}
	dir := filepath.Dir(f.path)
	tmp, err := os.CreateTemp(dir, f.tempPrefix()+"*")
	if err != nil {
		return fmt.Errorf("scheduler: write store: %w", err)
	}
	tmpName := tmp.Name()
	ok := false
	defer func() {
		if !ok {
			_ = tmp.Close()
			_ = os.Remove(tmpName)
		}
	}()
	if _, err := tmp.Write(append(data, '\n')); err != nil {
		return fmt.Errorf("scheduler: write store: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		return fmt.Errorf("scheduler: sync store: %w", err)
	}
	f.step("sync-temp")
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("scheduler: close store: %w", err)
	}
	if err := os.Rename(tmpName, f.path); err != nil {
		return fmt.Errorf("scheduler: replace store: %w", err)
	}
	ok = true
	f.step("rename")
	// The rename is only durable once the directory entry is.
	if err := f.syncDir(dir); err != nil {
		return fmt.Errorf("scheduler: sync store directory: %w", err)
	}
	return nil
}
