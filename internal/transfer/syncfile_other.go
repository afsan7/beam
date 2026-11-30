//go:build !darwin && !linux

package transfer

import "os"

// syncFile flushes f to the storage device.
func syncFile(f *os.File) error { return f.Sync() }
