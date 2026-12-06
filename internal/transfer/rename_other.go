//go:build !darwin && !linux

package transfer

import "os"

const haveRenameExcl = false

func renameNoReplace(*os.File, string, *os.File, string) error { return errNoRenameExcl }
