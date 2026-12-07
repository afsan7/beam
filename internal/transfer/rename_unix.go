//go:build darwin || linux

package transfer

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

const haveRenameExcl = true

// renameNoReplace renames oldName in oldDir to newName in newDir in one step,
// never replacing anything: an existing newName gives an error matching
// fs.ErrExist. It returns errNoRenameExcl if the file system or kernel does
// not support such renames. Other errors (EINVAL for a name or flag the file
// system rejects, EPERM from a sandbox) may concern this file alone; publish
// falls back for it without giving up on renames. Both names are single path components, so no
// symbolic link is followed. The folders stay open for the whole call.
func renameNoReplace(oldDir *os.File, oldName string, newDir *os.File, newName string) error {
	oldConn, err := oldDir.SyscallConn()
	if err != nil {
		return err
	}
	newConn, err := newDir.SyscallConn()
	if err != nil {
		return err
	}
	var rerr error
	cerr := oldConn.Control(func(from uintptr) {
		inner := newConn.Control(func(to uintptr) {
			for {
				rerr = renameExcl(int(from), oldName, int(to), newName)
				if rerr != unix.EINTR {
					return
				}
			}
		})
		if inner != nil {
			rerr = inner
		}
	})
	if cerr != nil {
		return cerr
	}
	switch {
	case rerr == nil:
		return nil
	case errors.Is(rerr, unix.ENOTSUP), errors.Is(rerr, unix.EOPNOTSUPP),
		errors.Is(rerr, unix.ENOSYS):
		return errNoRenameExcl
	}
	return &os.LinkError{Op: "rename", Old: oldName, New: newName, Err: rerr}
}
