//go:build !darwin

package transfer

import "strings"

// foldName folds a name for comparison. Windows (NTFS) ignores case but not
// Unicode normalization; Linux and others ignore neither, and manifests
// already refuse names that differ only in case, so case is folded
// everywhere to match.
func foldName(p string) string { return strings.ToLower(p) }
