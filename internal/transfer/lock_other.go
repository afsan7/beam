//go:build !darwin && !linux && !freebsd && !netbsd && !openbsd && !dragonfly && !windows

package transfer

import (
	"errors"
	"os"
)

// tryLock has no supported file lock on this platform, so session folders
// are never shared and resuming is off.
func tryLock(*os.File) (bool, error) {
	return false, errors.New("no file locking on this platform")
}
