//go:build unix

package scheduler

import (
	"errors"
	"os"
	"syscall"
)

// syncDir fsyncs dir so that a rename in it is durable. A file system that
// cannot sync a directory is not an error (see dirSyncUnsupported); nor is a
// directory that cannot be opened for reading, as before.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return nil
	}
	err = d.Sync()
	_ = d.Close()
	if err != nil && !dirSyncUnsupported(err) {
		return err
	}
	return nil
}

// dirSyncUnsupported reports whether a directory fsync failed only because
// the platform or file system does not support it. PostgreSQL ignores the
// same errors when it syncs a directory.
func dirSyncUnsupported(err error) bool {
	return errors.Is(err, errors.ErrUnsupported) || errors.Is(err, syscall.EINVAL) || errors.Is(err, syscall.ENOTSUP)
}
