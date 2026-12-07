//go:build !darwin && !linux

package transfer

import (
	"os"
	"runtime"
)

// syncFile flushes f to the storage device.
func syncFile(f *os.File) error { return f.Sync() }

// syncFolder flushes a folder's entries. Windows cannot flush a folder
// handle (NTFS journals folder changes), so there it does nothing.
func syncFolder(f *os.File) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	return f.Sync()
}
