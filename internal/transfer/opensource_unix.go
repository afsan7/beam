//go:build unix

package transfer

import (
	"errors"
	"os"
	"syscall"
	"time"
)

// leaseWait bounds retries of an open refused with EAGAIN, as happens while
// the kernel breaks another process's file lease (Linux waits up to 45s).
const leaseWait = 60 * time.Second

// openSource opens a planned file for reading. The open is always
// non-blocking so a FIFO swapped in since planning cannot hang it; the caller
// rejects anything that is not the planned regular file. A refused open is
// retried for a while, then a regular file is switched back to blocking mode.
func openSource(path string) (*os.File, error) {
	deadline := time.Now().Add(leaseWait)
	for {
		f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
		if errors.Is(err, syscall.EAGAIN) && time.Now().Before(deadline) {
			time.Sleep(100 * time.Millisecond)
			continue
		}
		if err != nil {
			return nil, err
		}
		if info, err := f.Stat(); err == nil && info.Mode().IsRegular() {
			if rc, err := f.SyscallConn(); err == nil {
				_ = rc.Control(func(fd uintptr) { _ = syscall.SetNonblock(int(fd), false) })
			}
		}
		return f, nil
	}
}
