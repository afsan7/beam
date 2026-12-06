package transfer

import (
	"os"
	"syscall"
)

// syncFile hands f's data to the storage device. os.File.Sync on macOS issues
// F_FULLFSYNC, which also drains the drive's own write cache and costs several
// milliseconds per file (a 7x slowdown for many small files). Plain fsync does
// not survive a power loss that empties the drive cache; that trade-off is
// the same one most file-transfer tools make, which do not sync at all.
func syncFile(f *os.File) error {
	for {
		err := syscall.Fsync(int(f.Fd()))
		if err != syscall.EINTR {
			return err
		}
	}
}

// syncFolder flushes a folder's entries, with plain fsync like syncFile.
func syncFolder(f *os.File) error { return syncFile(f) }
