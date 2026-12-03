//go:build !darwin && !linux && !freebsd && !openbsd && !netbsd && !dragonfly && !windows

package selfupdate

import (
	"fmt"
	"os"
)

func lockFile(*os.File) error {
	return fmt.Errorf("self-update locking is unsupported on this platform")
}
