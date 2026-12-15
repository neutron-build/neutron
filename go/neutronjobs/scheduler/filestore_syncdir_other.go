//go:build !unix

package scheduler

import "errors"

// syncDir does nothing where a directory cannot be fsynced through os.File:
// on Windows, Sync on a directory handle fails with "Access is denied", which
// would fail every Claim. The rename (MoveFileEx with replace) is then as
// durable as the file system's own metadata journaling makes it.
func syncDir(string) error { return nil }

// dirSyncUnsupported reports whether a directory fsync failed only because
// the platform does not support it.
func dirSyncUnsupported(err error) bool { return errors.Is(err, errors.ErrUnsupported) }
