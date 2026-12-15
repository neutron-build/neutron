//go:build unix

package scheduler

import (
	"errors"
	"os"
	"syscall"
	"testing"
)

// A file system that cannot sync a directory (EINVAL, ENOTSUP) does not fail
// every claim; a real I/O error still does.
func TestFileStoreDirectorySyncNotSupportedIsNotFatal(t *testing.T) {
	for _, err := range []error{syscall.EINVAL, syscall.ENOTSUP, errors.ErrUnsupported} {
		if !dirSyncUnsupported(err) {
			t.Errorf("dirSyncUnsupported(%v) = false", err)
		}
		if !dirSyncUnsupported(&os.PathError{Op: "sync", Path: "/x", Err: err}) {
			t.Errorf("dirSyncUnsupported(wrapped %v) = false", err)
		}
	}
	if dirSyncUnsupported(syscall.EIO) {
		t.Error("EIO treated as unsupported")
	}
}
