package transfer

import (
	"os"
	"syscall"
)

// syncFile flushes f's data to the storage device. Like the other platforms'
// syncFile it covers the file's contents only; the directory entry created
// when the file is published is not separately synced.
func syncFile(f *os.File) error {
	for {
		err := syscall.Fdatasync(int(f.Fd()))
		if err != syscall.EINTR {
			return err
		}
	}
}
