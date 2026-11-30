//go:build !windows

package transfer

// localPath converts a validated manifest path to a path for the local
// filesystem. Manifest paths are already slash-separated and safe on Unix.
func localPath(p string) string { return p }
