package transfer

import (
	"strings"

	"golang.org/x/text/unicode/norm"
)

// foldName folds a name the way macOS's default file system (APFS,
// case-insensitive) compares names: ignoring case and Unicode normalization.
func foldName(p string) string { return strings.ToLower(norm.NFC.String(p)) }
