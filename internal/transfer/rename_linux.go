package transfer

import "golang.org/x/sys/unix"

// renameExcl renames oldName in the folder oldDir to newName in newDir, failing
// with EEXIST if anything by that name exists there.
func renameExcl(oldDir int, oldName string, newDir int, newName string) error {
	return unix.Renameat2(oldDir, oldName, newDir, newName, unix.RENAME_NOREPLACE)
}
