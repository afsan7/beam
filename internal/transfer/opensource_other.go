//go:build !unix

package transfer

import "os"

// openSource opens a planned file for reading; the caller then rejects
// anything that is not the planned regular file.
func openSource(path string) (*os.File, error) { return os.Open(path) }
