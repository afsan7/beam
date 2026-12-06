package transfer

import (
	"os"
	"syscall"
)

// syncFile flushes f's data to the storage device. Like the other platforms'
// syncFile it covers the file's contents only; the folders files are
// published into are synced once at the end (Store.SyncFolders).
func syncFile(f *os.File) error {
	for {
		err := syscall.Fdatasync(int(f.Fd()))
		if err != syscall.EINTR {
			return err
		}
	}
}

// syncFolder flushes a folder's entries.
func syncFolder(f *os.File) error { return f.Sync() }
